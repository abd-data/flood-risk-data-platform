"""AWS Glue 4.0 PySpark Job 1: Bronze -> Silver & Quarantine (Incremental Watermark).

Reads raw Bronze JSON (batch + optional stream + optional dq_test),
tracks progress via s3://<bucket>/silver/_meta/watermark.json, merges only
new run_date=/dt= folders into only the touched year= Silver partitions,
enforces DQDL rules on the incoming batch (aborts if >20% quarantined),
and updates the watermark only after all writes succeed.

Pass --FORCE_FULL_REFRESH true to ignore the watermark and rebuild everything.
"""

from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timezone

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType

WATERMARK_KEY = "silver/_meta/watermark.json"
STAGE_PREFIX = "tmp/silver_merge_stage/"
OBS_COLUMNS = [
    "station",
    "date",
    "precipitation_sum",
    "rain_sum",
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
    "river_discharge",
    "ingested_at",
    "source_layer",
]


def _has_cli_arg(name: str) -> bool:
    prefix = f"--{name}"
    return any(a == prefix or a.startswith(f"{prefix}=") for a in sys.argv[1:])


def _parse_bool(value: str | None) -> bool:
    return str(value or "").strip().strip('"').lower() in ("true", "1", "yes")


def prefix_has_objects(s3_client, bucket: str, prefix: str) -> bool:
    resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def list_partition_values(s3_client, bucket: str, base_prefix: str, key_name: str) -> list[str]:
    """List sorted partition values under s3://<bucket>/<base_prefix><key_name>=<val>/."""
    pattern = re.compile(rf"^{re.escape(base_prefix)}{re.escape(key_name)}=([^/]+)/$")
    values: list[str] = []
    token: str | None = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": base_prefix, "Delimiter": "/"}
        if token:
            kwargs["ContinuationToken"] = token
        resp = s3_client.list_objects_v2(**kwargs)
        for cp in resp.get("CommonPrefixes", []):
            match = pattern.match(cp["Prefix"])
            if match:
                values.append(match.group(1))
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return sorted(set(values))


def delete_prefix(s3_client, bucket: str, prefix: str) -> None:
    """Remove all temporary objects under a staging prefix."""
    token: str | None = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        resp = s3_client.list_objects_v2(**kwargs)
        objects = [{"Key": obj["Key"]} for obj in resp.get("Contents", [])]
        if objects:
            s3_client.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")


def read_watermark(s3_client, bucket: str) -> dict | None:
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=WATERMARK_KEY)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except s3_client.exceptions.NoSuchKey:
        return None


def write_watermark(s3_client, bucket: str, payload: dict) -> None:
    s3_client.put_object(
        Bucket=bucket,
        Key=WATERMARK_KEY,
        Body=json.dumps(payload, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def select_new_batch_paths(
    s3_client,
    bucket: str,
    source: str,
    last_run_date: str | None,
    force_full: bool,
) -> tuple[list[str], str | None]:
    """Return (S3 paths to read, max run_date found among them)."""
    base_prefix = f"bronze/batch/{source}/"
    run_dates = list_partition_values(s3_client, bucket, base_prefix, "run_date")
    if not force_full and last_run_date:
        selected = [rd for rd in run_dates if rd > last_run_date]
    else:
        selected = run_dates
    paths = [f"s3://{bucket}/{base_prefix}run_date={rd}/" for rd in selected]
    max_rd = max(selected) if selected else None
    return paths, max_rd


def select_new_stream_paths(
    s3_client,
    bucket: str,
    last_stream_dt: str | None,
    force_full: bool,
) -> tuple[list[str], str | None]:
    base_prefix = "bronze/stream/"
    dts = list_partition_values(s3_client, bucket, base_prefix, "dt")
    if not dts:
        # Fallback if files sit directly under bronze/stream/ without dt= partitions.
        if (force_full or not last_stream_dt) and prefix_has_objects(s3_client, bucket, base_prefix):
            return [f"s3://{bucket}/{base_prefix}"], None
        return [], None
    selected = [d for d in dts if force_full or not last_stream_dt or d > last_stream_dt]
    paths = [f"s3://{bucket}/{base_prefix}dt={d}/" for d in selected]
    max_dt = max(selected) if selected else None
    return paths, max_dt


def read_json_paths(spark, paths: list[str], multi_line: bool = True) -> DataFrame:
    return (
        spark.read.option("multiLine", str(multi_line).lower())
        .option("recursiveFileLookup", "true")
        .json(paths)
    )


def ensure_meta_cols(df: DataFrame) -> DataFrame:
    """Attach station_slug and ingested_at whether _meta exists or not."""
    file_slug = F.regexp_extract(F.input_file_name(), r"([^/]+)\.json$", 1)
    if "_meta" in df.columns:
        meta_fields = set(df.schema["_meta"].dataType.fieldNames())
        slug_col = (
            F.coalesce(F.col("_meta.station_slug"), file_slug)
            if "station_slug" in meta_fields
            else file_slug
        )
        ing_col = (
            F.to_timestamp(F.col("_meta.ingested_at"))
            if "ingested_at" in meta_fields
            else F.current_timestamp()
        )
    else:
        slug_col = file_slug
        ing_col = F.current_timestamp()
    return df.withColumn("station_slug", F.lower(slug_col)).withColumn(
        "ingested_at", F.coalesce(ing_col, F.current_timestamp())
    )


def parse_weather_history(spark, paths: list[str], stations_df: DataFrame) -> DataFrame:
    raw = ensure_meta_cols(read_json_paths(spark, paths))
    zipped = F.arrays_zip(
        F.col("daily.time").alias("date"),
        F.col("daily.precipitation_sum").alias("precipitation_sum"),
        F.col("daily.rain_sum").alias("rain_sum"),
        F.col("daily.temperature_2m_max").alias("temperature_2m_max"),
        F.col("daily.temperature_2m_min").alias("temperature_2m_min"),
        F.col("daily.temperature_2m_mean").alias("temperature_2m_mean"),
    )
    flat = (
        raw.select("station_slug", "ingested_at", F.explode(zipped).alias("r"))
        .select(
            "station_slug",
            F.to_date(F.col("r.date")).alias("date"),
            F.col("r.precipitation_sum").cast(DoubleType()).alias("precipitation_sum"),
            F.col("r.rain_sum").cast(DoubleType()).alias("rain_sum"),
            F.col("r.temperature_2m_max").cast(DoubleType()).alias("temperature_2m_max"),
            F.col("r.temperature_2m_min").cast(DoubleType()).alias("temperature_2m_min"),
            F.col("r.temperature_2m_mean").cast(DoubleType()).alias("temperature_2m_mean"),
            "ingested_at",
        )
    )
    return flat.join(stations_df.select("station_slug", "station"), on="station_slug", how="left").drop("station_slug")


def parse_discharge_history(spark, paths: list[str], stations_df: DataFrame) -> DataFrame:
    raw = ensure_meta_cols(read_json_paths(spark, paths))
    zipped = F.arrays_zip(
        F.col("daily.time").alias("date"),
        F.col("daily.river_discharge").alias("river_discharge"),
    )
    flat = (
        raw.select("station_slug", "ingested_at", F.explode(zipped).alias("r"))
        .select(
            "station_slug",
            F.to_date(F.col("r.date")).alias("date"),
            F.col("r.river_discharge").cast(DoubleType()).alias("river_discharge"),
            "ingested_at",
        )
    )
    return flat.join(stations_df.select("station_slug", "station"), on="station_slug", how="left").drop("station_slug")


def parse_dq_test(spark, s3_client, bucket: str) -> DataFrame | None:
    """Optional synthetic dirty rows for demonstrating Quarantine & DQ gate."""
    if not prefix_has_objects(s3_client, bucket, "bronze/batch/dq_test/"):
        return None
    raw = spark.read.option("multiLine", "true").json(f"s3://{bucket}/bronze/batch/dq_test/")
    cols = set(raw.columns)

    def opt_col(name: str, dtype):
        return F.col(name).cast(dtype) if name in cols else F.lit(None).cast(dtype)

    return raw.select(
        opt_col("station", StringType()).alias("station"),
        F.to_date(opt_col("date", StringType())).alias("date"),
        opt_col("precipitation_sum", DoubleType()).alias("precipitation_sum"),
        opt_col("rain_sum", DoubleType()).alias("rain_sum"),
        opt_col("temperature_2m_max", DoubleType()).alias("temperature_2m_max"),
        opt_col("temperature_2m_min", DoubleType()).alias("temperature_2m_min"),
        opt_col("temperature_2m_mean", DoubleType()).alias("temperature_2m_mean"),
        opt_col("river_discharge", DoubleType()).alias("river_discharge"),
        F.coalesce(F.to_timestamp(opt_col("ingested_at", StringType())), F.current_timestamp()).alias("ingested_at"),
        F.lit("dq_test").alias("source_layer"),
    )


def parse_stream_observations(spark, stream_paths: list[str]) -> DataFrame | None:
    """Optional Phase 2 Firehose JSONL records in bronze/stream/."""
    if not stream_paths:
        return None
    raw = read_json_paths(spark, stream_paths, multi_line=False)
    if "record_type" in raw.columns:
        raw = raw.filter(F.col("record_type").isin("daily_observation", "observation", "weather_discharge"))
    cols = set(raw.columns)
    if "station" not in cols or "date" not in cols:
        return None

    def opt_col(name: str, dtype):
        return F.col(name).cast(dtype) if name in cols else F.lit(None).cast(dtype)

    return raw.select(
        opt_col("station", StringType()).alias("station"),
        F.to_date(opt_col("date", StringType())).alias("date"),
        opt_col("precipitation_sum", DoubleType()).alias("precipitation_sum"),
        opt_col("rain_sum", DoubleType()).alias("rain_sum"),
        opt_col("temperature_2m_max", DoubleType()).alias("temperature_2m_max"),
        opt_col("temperature_2m_min", DoubleType()).alias("temperature_2m_min"),
        opt_col("temperature_2m_mean", DoubleType()).alias("temperature_2m_mean"),
        opt_col("river_discharge", DoubleType()).alias("river_discharge"),
        F.coalesce(F.to_timestamp(opt_col("ingested_at", StringType())), F.current_timestamp()).alias("ingested_at"),
        F.lit("stream").alias("source_layer"),
    )


def merge_and_overwrite_silver_table(
    spark,
    s3_client,
    bucket: str,
    table_prefix: str,
    new_df: DataFrame,
    key_cols: list[str],
    force_full: bool,
) -> None:
    """Safely merge incremental rows into an unpartitioned Silver table via staging."""
    stage_prefix = f"{STAGE_PREFIX}{table_prefix.strip('/').split('/')[-1]}/"
    target_path = f"s3://{bucket}/{table_prefix}"
    w = Window.partitionBy(*key_cols).orderBy(F.col("ingested_at").desc())

    try:
        if not force_full and prefix_has_objects(s3_client, bucket, table_prefix):
            spark.read.parquet(target_path).write.mode("overwrite").parquet(f"s3://{bucket}/{stage_prefix}")
            existing_df = spark.read.parquet(f"s3://{bucket}/{stage_prefix}")
            merged = existing_df.unionByName(new_df, allowMissingColumns=True)
        else:
            merged = new_df

        deduped = merged.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
        deduped.write.mode("overwrite").parquet(target_path)
    finally:
        delete_prefix(s3_client, bucket, stage_prefix)


def process_forecasts_and_gdacs(
    spark,
    s3_client,
    bucket: str,
    stations_df: DataFrame,
    last_batch_run_date: str | None,
    force_full: bool,
) -> list[str]:
    """Process only new run_date= folders for companion Silver tables. Returns max run_dates seen."""
    seen_run_dates: list[str] = []

    # Hourly forecast weather
    fw_paths, fw_max = select_new_batch_paths(s3_client, bucket, "forecast_weather", last_batch_run_date, force_full)
    if fw_paths:
        raw_fw = ensure_meta_cols(read_json_paths(spark, fw_paths))
        fw = (
            raw_fw.select(
                "station_slug",
                "ingested_at",
                F.explode(
                    F.arrays_zip(
                        F.col("hourly.time").alias("hour"),
                        F.col("hourly.precipitation").alias("precipitation"),
                    )
                ).alias("r"),
            )
            .select(
                "station_slug",
                F.to_timestamp(F.col("r.hour")).alias("hour"),
                F.col("r.precipitation").cast(DoubleType()).alias("precipitation"),
                "ingested_at",
            )
            .join(stations_df.select("station_slug", "station"), on="station_slug", how="inner")
            .drop("station_slug")
        )
        merge_and_overwrite_silver_table(
            spark, s3_client, bucket, "silver/forecast_weather/", fw, ["station", "hour"], force_full
        )
        if fw_max:
            seen_run_dates.append(fw_max)

    # Daily forecast discharge
    fd_paths, fd_max = select_new_batch_paths(s3_client, bucket, "forecast_discharge", last_batch_run_date, force_full)
    if fd_paths:
        raw_fd = ensure_meta_cols(read_json_paths(spark, fd_paths))
        fd = (
            raw_fd.select(
                "station_slug",
                "ingested_at",
                F.explode(
                    F.arrays_zip(
                        F.col("daily.time").alias("date"),
                        F.col("daily.river_discharge").alias("river_discharge"),
                    )
                ).alias("r"),
            )
            .select(
                "station_slug",
                F.to_date(F.col("r.date")).alias("date"),
                F.col("r.river_discharge").cast(DoubleType()).alias("river_discharge"),
                "ingested_at",
            )
            .join(stations_df.select("station_slug", "station"), on="station_slug", how="inner")
            .drop("station_slug")
        )
        merge_and_overwrite_silver_table(
            spark, s3_client, bucket, "silver/forecast_discharge/", fd, ["station", "date"], force_full
        )
        if fd_max:
            seen_run_dates.append(fd_max)

    # GDACS disaster alerts (Nepal filter)
    g_paths, g_max = select_new_batch_paths(s3_client, bucket, "gdacs", last_batch_run_date, force_full)
    if g_paths:
        raw_g = ensure_meta_cols(read_json_paths(spark, g_paths))
        gdacs = (
            raw_g.select("ingested_at", F.explode(F.col("features")).alias("f"))
            .select(
                F.col("f.properties.eventid").cast(StringType()).alias("event_id"),
                F.col("f.properties.name").cast(StringType()).alias("name"),
                F.col("f.properties.country").cast(StringType()).alias("country"),
                F.col("f.properties.alertlevel").cast(StringType()).alias("alert"),
                F.to_timestamp(F.col("f.properties.fromdate")).alias("from_ts"),
                F.to_timestamp(F.col("f.properties.todate")).alias("to_ts"),
                F.when(F.col("f.geometry.type") == "Point", F.col("f.geometry.coordinates").getItem(1))
                .cast(DoubleType())
                .alias("lat"),
                F.when(F.col("f.geometry.type") == "Point", F.col("f.geometry.coordinates").getItem(0))
                .cast(DoubleType())
                .alias("lon"),
                "ingested_at",
            )
            .filter(F.lower(F.coalesce(F.col("country"), F.lit(""))).contains("nepal"))
            .filter(F.col("event_id").isNotNull())
            .withColumn("from_date", F.to_date("from_ts"))
            .withColumn("to_date", F.to_date("to_ts"))
        )
        merge_and_overwrite_silver_table(
            spark, s3_client, bucket, "silver/gdacs_events/", gdacs, ["event_id"], force_full
        )
        if g_max:
            seen_run_dates.append(g_max)

    return seen_run_dates


def coalesce_with_existing(new_df: DataFrame, existing_df: DataFrame) -> DataFrame:
    """Losslessly merge new rows over existing rows on (station, date).

    If a newer pull only updated weather OR discharge, keep the untouched
    measurements from the existing Silver row instead of overwriting with NULL.
    """
    value_cols = [
        "precipitation_sum",
        "rain_sum",
        "temperature_2m_max",
        "temperature_2m_min",
        "temperature_2m_mean",
        "river_discharge",
    ]
    joined = existing_df.alias("e").join(new_df.alias("n"), on=["station", "date"], how="full_outer")
    new_wins = F.col("n.ingested_at").isNotNull() & (
        F.col("e.ingested_at").isNull() | (F.col("n.ingested_at") >= F.col("e.ingested_at"))
    )

    select_exprs = [F.col("station"), F.col("date")]
    for col_name in value_cols:
        select_exprs.append(
            F.when(new_wins, F.coalesce(F.col(f"n.{col_name}"), F.col(f"e.{col_name}")))
            .otherwise(F.coalesce(F.col(f"e.{col_name}"), F.col(f"n.{col_name}")))
            .alias(col_name)
        )
    select_exprs.extend(
        [
            F.when(new_wins, F.col("n.ingested_at")).otherwise(F.col("e.ingested_at")).alias("ingested_at"),
            F.when(new_wins, F.col("n.source_layer")).otherwise(F.col("e.source_layer")).alias("source_layer"),
        ]
    )
    return joined.select(*select_exprs)


def main() -> None:
    optional_args = [a for a in ("DQ_MAX_REJECT_RATIO", "FORCE_FULL_REFRESH") if _has_cli_arg(a)]
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_NAME", *optional_args])

    bucket = args["BUCKET_NAME"]
    max_reject_ratio = float(args.get("DQ_MAX_REJECT_RATIO", "0.20"))
    force_full_flag = _parse_bool(args.get("FORCE_FULL_REFRESH"))
    run_ts = datetime.now(timezone.utc).isoformat()

    sc = SparkContext()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    job = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)

    s3_client = boto3.client("s3")

    # 1. Read watermark to decide full vs incremental mode
    wm = read_watermark(s3_client, bucket)
    last_batch_run_date = None if force_full_flag else (wm or {}).get("last_batch_run_date")
    last_stream_dt = None if force_full_flag else (wm or {}).get("last_stream_dt")
    is_full_refresh = force_full_flag or wm is None

    print(
        json.dumps(
            {
                "mode": "full_refresh" if is_full_refresh else "incremental",
                "force_full_flag": force_full_flag,
                "previous_batch_watermark": last_batch_run_date,
                "previous_stream_watermark": last_stream_dt,
            }
        )
    )

    # 2. Station lookup
    stations_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(f"s3://{bucket}/bronze/lookup/stations.csv")
        .select(
            F.trim(F.col("station")).alias("station"),
            F.col("lat").cast(DoubleType()).alias("lat"),
            F.col("lon").cast(DoubleType()).alias("lon"),
            F.col("elev").cast(DoubleType()).alias("elev"),
        )
        .withColumn("station_slug", F.regexp_replace(F.lower(F.col("station")), r"[^a-z0-9]+", "_"))
        .withColumn("station_slug", F.regexp_replace(F.col("station_slug"), r"^_|_$", ""))
    )

    # 3. Select only new Bronze folders since watermark
    weather_paths, weather_max_rd = select_new_batch_paths(
        s3_client, bucket, "weather_history", last_batch_run_date, is_full_refresh
    )
    discharge_paths, discharge_max_rd = select_new_batch_paths(
        s3_client, bucket, "discharge_history", last_batch_run_date, is_full_refresh
    )
    stream_paths, stream_max_dt = select_new_stream_paths(
        s3_client, bucket, last_stream_dt, is_full_refresh
    )
    dq_test_df = parse_dq_test(spark, s3_client, bucket)

    if is_full_refresh and (not weather_paths or not discharge_paths):
        raise RuntimeError(
            f"Missing required Bronze data in s3://{bucket}/bronze/batch/ "
            f"(weather={bool(weather_paths)}, discharge={bool(discharge_paths)}). Run Lambda 1 first."
        )

    # 4. Parse & dedupe incoming observations
    w_obs = Window.partitionBy("station", "date").orderBy(F.col("ingested_at").desc())
    weather_dupes = 0
    discharge_dupes = 0

    if weather_paths:
        weather_raw = parse_weather_history(spark, weather_paths, stations_df)
        weather_dedup = weather_raw.withColumn("_rn", F.row_number().over(w_obs)).filter(F.col("_rn") == 1).drop("_rn")
        weather_dupes = weather_raw.count() - weather_dedup.count()
    else:
        weather_dedup = None

    if discharge_paths:
        discharge_raw = parse_discharge_history(spark, discharge_paths, stations_df)
        discharge_dedup = (
            discharge_raw.withColumn("_rn", F.row_number().over(w_obs)).filter(F.col("_rn") == 1).drop("_rn")
        )
        discharge_dupes = discharge_raw.count() - discharge_dedup.count()
    else:
        discharge_dedup = None

    frames_to_union: list[DataFrame] = []
    if weather_dedup is not None and discharge_dedup is not None:
        batch_joined = (
            weather_dedup.alias("w")
            .join(discharge_dedup.alias("d"), on=["station", "date"], how="full_outer")
            .select(
                "station",
                "date",
                F.col("w.precipitation_sum").alias("precipitation_sum"),
                F.col("w.rain_sum").alias("rain_sum"),
                F.col("w.temperature_2m_max").alias("temperature_2m_max"),
                F.col("w.temperature_2m_min").alias("temperature_2m_min"),
                F.col("w.temperature_2m_mean").alias("temperature_2m_mean"),
                F.col("d.river_discharge").alias("river_discharge"),
                F.greatest(F.col("w.ingested_at"), F.col("d.ingested_at")).alias("ingested_at"),
                F.lit("batch").alias("source_layer"),
            )
        )
        frames_to_union.append(batch_joined)
    elif weather_dedup is not None:
        frames_to_union.append(
            weather_dedup.withColumn("river_discharge", F.lit(None).cast(DoubleType()))
            .withColumn("source_layer", F.lit("batch"))
            .select(*OBS_COLUMNS)
        )
    elif discharge_dedup is not None:
        frames_to_union.append(
            discharge_dedup.withColumn("precipitation_sum", F.lit(None).cast(DoubleType()))
            .withColumn("rain_sum", F.lit(None).cast(DoubleType()))
            .withColumn("temperature_2m_max", F.lit(None).cast(DoubleType()))
            .withColumn("temperature_2m_min", F.lit(None).cast(DoubleType()))
            .withColumn("temperature_2m_mean", F.lit(None).cast(DoubleType()))
            .withColumn("source_layer", F.lit("batch"))
            .select(*OBS_COLUMNS)
        )

    stream_df = parse_stream_observations(spark, stream_paths)
    if stream_df is not None:
        frames_to_union.append(stream_df)
    if dq_test_df is not None:
        frames_to_union.append(dq_test_df)

    updated_years: list[int] = []
    batch_run_dates = [rd for rd in (weather_max_rd, discharge_max_rd) if rd]

    if frames_to_union:
        incoming = frames_to_union[0]
        for df in frames_to_union[1:]:
            incoming = incoming.unionByName(df)

        rows_in_incoming = incoming.count()
        non_dq_in = incoming.filter(F.col("source_layer") != "dq_test")
        dq_only_in = incoming.filter(F.col("source_layer") == "dq_test")
        non_dq_dedup = (
            non_dq_in.withColumn("_rn", F.row_number().over(w_obs)).filter(F.col("_rn") == 1).drop("_rn")
        )
        cross_dupes = non_dq_in.count() - non_dq_dedup.count()
        duplicates_removed = int(weather_dupes + discharge_dupes + cross_dupes)

        # Determine which year= partitions the incoming batch touches
        year_rows = (
            non_dq_dedup.filter(F.col("date").isNotNull())
            .select(F.year("date").alias("year"))
            .distinct()
            .collect()
        )
        touched_years = sorted(int(r["year"]) for r in year_rows if r["year"] is not None)

        # Merge incoming rows ONLY with existing Silver rows for touched_years (lossless coalesce)
        obs_stage_prefix = f"{STAGE_PREFIX}daily_observations/"
        try:
            existing_paths: list[str] = []
            if not is_full_refresh:
                for yr in touched_years:
                    yr_prefix = f"silver/daily_observations/year={yr}/"
                    if prefix_has_objects(s3_client, bucket, yr_prefix):
                        existing_paths.append(f"s3://{bucket}/{yr_prefix}")

            if existing_paths:
                spark.read.option("basePath", f"s3://{bucket}/silver/daily_observations/").parquet(
                    *existing_paths
                ).select(*OBS_COLUMNS).write.mode("overwrite").parquet(f"s3://{bucket}/{obs_stage_prefix}")
                existing_staged = spark.read.parquet(f"s3://{bucket}/{obs_stage_prefix}")
                merged_non_dq = coalesce_with_existing(non_dq_dedup, existing_staged)
            else:
                merged_non_dq = non_dq_dedup

            # Keep dq_test rows separate so they test Quarantine without overwriting real rows
            candidate_df = merged_non_dq.unionByName(dq_only_in)
            enriched = candidate_df.join(stations_df.drop("station_slug"), on="station", how="left")

            # DQDL-equivalent row-level validation
            reason_expr = F.concat_ws(
                ";",
                F.when(F.col("station").isNull() | F.col("lat").isNull(), F.lit("invalid_station")),
                F.when(F.col("date").isNull(), F.lit("null_date")),
                F.when(F.col("river_discharge").isNull(), F.lit("null_river_discharge")),
                F.when(F.col("river_discharge") < 0, F.lit("negative_river_discharge")),
                F.when(F.col("precipitation_sum").isNull(), F.lit("null_precipitation_sum")),
                F.when(F.col("precipitation_sum") < 0, F.lit("negative_precipitation_sum")),
            )
            flagged = enriched.withColumn("rejection_reason", reason_expr)

            clean_df = (
                flagged.filter(F.col("rejection_reason") == "")
                .drop("rejection_reason")
                .withColumn("year", F.year("date"))
                .withColumn("month", F.month("date"))
            )
            quarantine_df = (
                flagged.filter(F.col("rejection_reason") != "")
                .withColumn("quarantined_at", F.lit(run_ts))
            )

            rows_clean = clean_df.count()
            rows_quarantined = quarantine_df.count()

            # Compute DQ reject ratio on the newly arrived batch so old good history
            # cannot mask a bad daily run.
            incoming_enriched = (
                non_dq_dedup.unionByName(dq_only_in)
                .join(stations_df.drop("station_slug"), on="station", how="left")
                .withColumn("rejection_reason", reason_expr)
            )
            incoming_total = incoming_enriched.count()
            incoming_bad = incoming_enriched.filter(F.col("rejection_reason") != "").count()
            quarantine_ratio = (incoming_bad / incoming_total) if incoming_total > 0 else 0.0
            dq_gate_passed = quarantine_ratio <= max_reject_ratio

            if rows_quarantined > 0:
                quarantine_df.write.mode("overwrite").parquet(f"s3://{bucket}/quarantine/rejected_rows/")

            dq_metrics = spark.createDataFrame(
                [
                    (
                        int(rows_in_incoming + weather_dupes + discharge_dupes),
                        int(rows_clean),
                        int(duplicates_removed),
                        int(rows_quarantined),
                        float(round(quarantine_ratio, 6)),
                        bool(dq_gate_passed),
                        run_ts,
                    )
                ],
                [
                    "rows_in",
                    "rows_clean",
                    "duplicates_removed",
                    "rows_quarantined",
                    "quarantine_ratio",
                    "dq_gate_passed",
                    "run_timestamp",
                ],
            )
            dq_metrics.write.mode("overwrite").parquet(f"s3://{bucket}/silver/data_quality_metrics/")

            print(
                json.dumps(
                    {
                        "mode": "full_refresh" if is_full_refresh else "incremental",
                        "touched_years": touched_years,
                        "rows_in_batch": int(rows_in_incoming + weather_dupes + discharge_dupes),
                        "rows_clean_written": int(rows_clean),
                        "duplicates_removed": int(duplicates_removed),
                        "rows_quarantined": int(rows_quarantined),
                        "batch_quarantine_ratio": round(quarantine_ratio, 6),
                        "max_reject_ratio": max_reject_ratio,
                        "dq_gate_passed": dq_gate_passed,
                    }
                )
            )

            if not dq_gate_passed:
                raise RuntimeError(
                    f"DQDL quality gate FAILED: {incoming_bad}/{incoming_total} incoming rows quarantined "
                    f"({quarantine_ratio:.1%} > {max_reject_ratio:.1%}). Watermark NOT updated."
                )

            if is_full_refresh or touched_years:
                # Dynamic partition overwrite replaces ONLY the touched year= folders.
                clean_df.write.mode("overwrite").partitionBy("year").parquet(
                    f"s3://{bucket}/silver/daily_observations/"
                )
                updated_years = touched_years
        finally:
            delete_prefix(s3_client, bucket, obs_stage_prefix)
    else:
        print(json.dumps({"message": "No new weather/discharge/stream folders to process."}))

    # 5. Companion Silver tables (incremental by run_date=)
    companion_run_dates = process_forecasts_and_gdacs(
        spark, s3_client, bucket, stations_df, last_batch_run_date, is_full_refresh
    )
    all_new_run_dates = batch_run_dates + companion_run_dates
    new_last_batch_run = max(all_new_run_dates) if all_new_run_dates else (wm or {}).get("last_batch_run_date")
    new_last_stream_dt = stream_max_dt if stream_max_dt else (wm or {}).get("last_stream_dt")

    # 6. Persist watermark ONLY after all writes & DQ checks succeed
    write_watermark(
        s3_client,
        bucket,
        {
            "last_batch_run_date": new_last_batch_run,
            "last_stream_dt": new_last_stream_dt,
            "updated_years": updated_years,
            "full_refresh": bool(is_full_refresh),
            "updated_at": run_ts,
        },
    )
    print(
        json.dumps(
            {
                "watermark_saved": True,
                "last_batch_run_date": new_last_batch_run,
                "last_stream_dt": new_last_stream_dt,
                "updated_years": updated_years,
                "full_refresh": bool(is_full_refresh),
            }
        )
    )

    job.commit()


if __name__ == "__main__":
    main()
