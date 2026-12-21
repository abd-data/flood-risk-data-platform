"""AWS Glue 4.0 PySpark Job 1: Bronze -> Silver & Quarantine.

Reads raw Bronze JSON (batch + optional stream + optional dq_test),
joins stations.csv, deduplicates by newest ingested_at, enforces DQDL rules,
aborts if >20% of rows are quarantined, and writes partitioned Parquet.
"""

from __future__ import annotations

import json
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


def prefix_has_objects(s3_client, bucket: str, prefix: str) -> bool:
    resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def read_json_recursive(spark, path: str, multi_line: bool = True) -> DataFrame:
    return (
        spark.read.option("multiLine", str(multi_line).lower())
        .option("recursiveFileLookup", "true")
        .json(path)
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


def parse_weather_history(spark, bucket: str, stations_df: DataFrame) -> DataFrame:
    raw = read_json_recursive(spark, f"s3://{bucket}/bronze/batch/weather_history/")
    raw = ensure_meta_cols(raw)
    zipped = F.arrays_zip(
        F.col("daily.time").alias("date"),
        F.col("daily.precipitation_sum").alias("precipitation_sum"),
        F.col("daily.rain_sum").alias("rain_sum"),
        F.col("daily.temperature_2m_max").alias("temperature_2m_max"),
        F.col("daily.temperature_2m_min").alias("temperature_2m_min"),
        F.col("daily.temperature_2m_mean").alias("temperature_2m_mean"),
    )
    exploded = raw.select("station_slug", "ingested_at", F.explode(zipped).alias("r"))
    flat = exploded.select(
        "station_slug",
        F.to_date(F.col("r.date")).alias("date"),
        F.col("r.precipitation_sum").cast(DoubleType()).alias("precipitation_sum"),
        F.col("r.rain_sum").cast(DoubleType()).alias("rain_sum"),
        F.col("r.temperature_2m_max").cast(DoubleType()).alias("temperature_2m_max"),
        F.col("r.temperature_2m_min").cast(DoubleType()).alias("temperature_2m_min"),
        F.col("r.temperature_2m_mean").cast(DoubleType()).alias("temperature_2m_mean"),
        "ingested_at",
    )
    return flat.join(stations_df.select("station_slug", "station"), on="station_slug", how="left").drop("station_slug")


def parse_discharge_history(spark, bucket: str, stations_df: DataFrame) -> DataFrame:
    raw = read_json_recursive(spark, f"s3://{bucket}/bronze/batch/discharge_history/")
    raw = ensure_meta_cols(raw)
    zipped = F.arrays_zip(
        F.col("daily.time").alias("date"),
        F.col("daily.river_discharge").alias("river_discharge"),
    )
    exploded = raw.select("station_slug", "ingested_at", F.explode(zipped).alias("r"))
    flat = exploded.select(
        "station_slug",
        F.to_date(F.col("r.date")).alias("date"),
        F.col("r.river_discharge").cast(DoubleType()).alias("river_discharge"),
        "ingested_at",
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


def parse_stream_observations(spark, s3_client, bucket: str) -> DataFrame | None:
    """Optional Phase 2 Firehose JSONL records in bronze/stream/."""
    if not prefix_has_objects(s3_client, bucket, "bronze/stream/"):
        return None
    raw = read_json_recursive(spark, f"s3://{bucket}/bronze/stream/", multi_line=False)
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


def process_forecasts_and_gdacs(spark, s3_client, bucket: str, stations_df: DataFrame) -> None:
    # Hourly forecast weather
    if prefix_has_objects(s3_client, bucket, "bronze/batch/forecast_weather/"):
        raw_fw = ensure_meta_cols(read_json_recursive(spark, f"s3://{bucket}/bronze/batch/forecast_weather/"))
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
        w = Window.partitionBy("station", "hour").orderBy(F.col("ingested_at").desc())
        fw = fw.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
        fw.write.mode("overwrite").parquet(f"s3://{bucket}/silver/forecast_weather/")

    # Daily forecast discharge
    if prefix_has_objects(s3_client, bucket, "bronze/batch/forecast_discharge/"):
        raw_fd = ensure_meta_cols(read_json_recursive(spark, f"s3://{bucket}/bronze/batch/forecast_discharge/"))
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
        w = Window.partitionBy("station", "date").orderBy(F.col("ingested_at").desc())
        fd = fd.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
        fd.write.mode("overwrite").parquet(f"s3://{bucket}/silver/forecast_discharge/")

    # GDACS disaster alerts (Nepal filter)
    if prefix_has_objects(s3_client, bucket, "bronze/batch/gdacs/"):
        raw_g = ensure_meta_cols(read_json_recursive(spark, f"s3://{bucket}/bronze/batch/gdacs/"))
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
        )
        w = Window.partitionBy("event_id").orderBy(F.col("ingested_at").desc())
        gdacs = (
            gdacs.withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
            .withColumn("from_date", F.to_date("from_ts"))
            .withColumn("to_date", F.to_date("to_ts"))
        )
        gdacs.write.mode("overwrite").parquet(f"s3://{bucket}/silver/gdacs_events/")


def main() -> None:
    optional_args = ["DQ_MAX_REJECT_RATIO"]
    resolved_optional = [a for a in optional_args if f"--{a}" in sys.argv]
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_NAME", *resolved_optional])

    bucket = args["BUCKET_NAME"]
    max_reject_ratio = float(args.get("DQ_MAX_REJECT_RATIO", "0.20"))
    run_ts = datetime.now(timezone.utc).isoformat()

    sc = SparkContext()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    job = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)

    s3_client = boto3.client("s3")

    # 1. Station lookup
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

    # 2. Parse & dedupe weather + discharge history before joining
    has_weather = prefix_has_objects(s3_client, bucket, "bronze/batch/weather_history/")
    has_discharge = prefix_has_objects(s3_client, bucket, "bronze/batch/discharge_history/")
    if not has_weather or not has_discharge:
        raise RuntimeError(
            f"Missing required Bronze data in s3://{bucket}/bronze/batch/ "
            f"(weather={has_weather}, discharge={has_discharge}). Run Lambda 1 first."
        )

    weather_raw = parse_weather_history(spark, bucket, stations_df)
    discharge_raw = parse_discharge_history(spark, bucket, stations_df)

    w_obs = Window.partitionBy("station", "date").orderBy(F.col("ingested_at").desc())
    weather_dedup = weather_raw.withColumn("_rn", F.row_number().over(w_obs)).filter(F.col("_rn") == 1).drop("_rn")
    discharge_dedup = discharge_raw.withColumn("_rn", F.row_number().over(w_obs)).filter(F.col("_rn") == 1).drop("_rn")

    weather_dupes = weather_raw.count() - weather_dedup.count()
    discharge_dupes = discharge_raw.count() - discharge_dedup.count()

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

    combined = batch_joined
    stream_df = parse_stream_observations(spark, s3_client, bucket)
    if stream_df is not None:
        combined = combined.unionByName(stream_df)

    dq_test_df = parse_dq_test(spark, s3_client, bucket)
    if dq_test_df is not None:
        combined = combined.unionByName(dq_test_df)

    rows_in_combined = combined.count()

    # Final dedupe across batch + stream by newest ingested_at (keep dq_test rows separate so they test Quarantine)
    non_dq = combined.filter(F.col("source_layer") != "dq_test")
    dq_only = combined.filter(F.col("source_layer") == "dq_test")
    non_dq_dedup = non_dq.withColumn("_rn", F.row_number().over(w_obs)).filter(F.col("_rn") == 1).drop("_rn")
    cross_dupes = non_dq.count() - non_dq_dedup.count()
    deduped = non_dq_dedup.unionByName(dq_only)

    duplicates_removed = int(weather_dupes + discharge_dupes + cross_dupes)

    # 3. Join station metadata
    enriched = deduped.join(stations_df.drop("station_slug"), on="station", how="left")

    # 4. DQDL-equivalent row-level validation
    # Rules: IsComplete river_discharge, IsComplete precipitation_sum,
    #        river_discharge >= 0, precipitation_sum >= 0, valid station & date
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
    rows_evaluated = rows_clean + rows_quarantined
    quarantine_ratio = (rows_quarantined / rows_evaluated) if rows_evaluated > 0 else 0.0
    dq_gate_passed = quarantine_ratio <= max_reject_ratio

    # Always write Quarantine so operators can inspect rejected rows even on gate failure.
    if rows_quarantined > 0:
        quarantine_df.write.mode("overwrite").parquet(f"s3://{bucket}/quarantine/rejected_rows/")

    dq_metrics = spark.createDataFrame(
        [
            (
                int(rows_in_combined + weather_dupes + discharge_dupes),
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
                "rows_in": int(rows_in_combined + weather_dupes + discharge_dupes),
                "rows_clean": int(rows_clean),
                "duplicates_removed": int(duplicates_removed),
                "rows_quarantined": int(rows_quarantined),
                "quarantine_ratio": round(quarantine_ratio, 6),
                "max_reject_ratio": max_reject_ratio,
                "dq_gate_passed": dq_gate_passed,
            }
        )
    )

    if not dq_gate_passed:
        raise RuntimeError(
            f"DQDL quality gate FAILED: {rows_quarantined}/{rows_evaluated} rows quarantined "
            f"({quarantine_ratio:.1%} > {max_reject_ratio:.1%})."
        )

    clean_df.write.mode("overwrite").partitionBy("year").parquet(
        f"s3://{bucket}/silver/daily_observations/"
    )

    # 5. Companion Silver tables (different grains)
    process_forecasts_and_gdacs(spark, s3_client, bucket, stations_df)

    job.commit()


if __name__ == "__main__":
    main()
