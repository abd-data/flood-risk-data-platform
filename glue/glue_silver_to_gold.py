"""AWS Glue 4.0 PySpark Job 2: Silver -> Gold + station_thresholds.json.

Produces 5 analytics-ready Parquet tables under s3://<bucket>/gold/ plus a
lightweight station_thresholds.json file for Phase 2 Lambda 2 cold-start alerts.

Incremental mode (default): reads silver/_meta/watermark.json and overwrites
ONLY the updated year= partition(s) of gold/daily_flood_risk/, while keeping
small summary tables (station_thresholds, lag_summary, gdacs_matches,
data_quality) accurate.

Pass --FORCE_FULL_REFRESH true to rebuild all years in gold/daily_flood_risk/.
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
from pyspark.sql import Window
from pyspark.sql import functions as F

WATERMARK_KEY = "silver/_meta/watermark.json"
THRESHOLDS_STAGE_PREFIX = "tmp/station_thresholds_stage/"
THRESHOLD_COLS = [
    "station",
    "lat",
    "lon",
    "elev",
    "median_discharge",
    "p90_discharge",
    "p95_discharge",
    "p99_discharge",
    "max_discharge",
    "mean_discharge",
    "obs_count",
    "valid_from",
    "valid_to",
    "is_current",
]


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


def _threshold_signature_expr(prefix: str = ""):
    """Rounded attribute key used to detect real SCD Type 2 threshold/pin changes."""
    def c(name: str):
        return F.col(f"{prefix}{name}")

    return F.concat_ws(
        "|",
        F.coalesce(F.round(c("lat"), 5).cast("string"), F.lit("")),
        F.coalesce(F.round(c("lon"), 5).cast("string"), F.lit("")),
        F.coalesce(F.round(c("elev"), 2).cast("string"), F.lit("")),
        F.coalesce(F.round(c("median_discharge"), 2).cast("string"), F.lit("")),
        F.coalesce(F.round(c("p90_discharge"), 2).cast("string"), F.lit("")),
        F.coalesce(F.round(c("p95_discharge"), 2).cast("string"), F.lit("")),
        F.coalesce(F.round(c("p99_discharge"), 2).cast("string"), F.lit("")),
    )


def apply_scd2_thresholds(spark, s3_client, bucket: str, snapshot_df, run_date_str: str):
    """Maintain SCD Type 2 history on gold/station_thresholds/.

    Tracks changes to coordinates (lat/lon/elev) and flood thresholds
    (median/p90/p95/p99). Rolling summary counters (max/mean/obs_count) update
    in place on the active row so incremental daily runs do not create noisy
    versions unless a threshold or coordinate genuinely changes.

    Returns a DataFrame containing ONLY active rows (is_current == True).
    """
    target_prefix = "gold/station_thresholds/"
    target_path = f"s3://{bucket}/{target_prefix}"
    stage_path = f"s3://{bucket}/{THRESHOLDS_STAGE_PREFIX}"
    run_date_col = F.to_date(F.lit(run_date_str))
    null_date = F.lit(None).cast("date")

    if not prefix_has_objects(s3_client, bucket, target_prefix):
        initial = (
            snapshot_df.withColumn("valid_from", run_date_col)
            .withColumn("valid_to", null_date)
            .withColumn("is_current", F.lit(True))
            .select(*THRESHOLD_COLS)
        )
        initial.write.mode("overwrite").parquet(target_path)
        return initial

    try:
        # Stage existing Parquet before overwriting target_path.
        spark.read.parquet(target_path).write.mode("overwrite").parquet(stage_path)
        existing = spark.read.parquet(stage_path)
        existing_cols = set(existing.columns)

        # Upgrade legacy SCD Type 1 rows transparently on first SCD2 run.
        if "valid_from" not in existing_cols:
            existing = existing.withColumn("valid_from", F.to_date(F.lit("2021-01-01")))
        if "valid_to" not in existing_cols:
            existing = existing.withColumn("valid_to", null_date)
        if "is_current" not in existing_cols:
            existing = existing.withColumn("is_current", F.lit(True))
        existing = existing.select(*THRESHOLD_COLS)

        history_closed = existing.filter(F.col("is_current") == False)  # noqa: E712
        existing_active = existing.filter(F.col("is_current") == True)  # noqa: E712

        old_sig = existing_active.withColumn("_old_sig", _threshold_signature_expr())
        new_sig = snapshot_df.withColumn("_new_sig", _threshold_signature_expr())
        joined = old_sig.alias("o").join(
            new_sig.alias("n"),
            on=F.col("o.station") == F.col("n.station"),
            how="full_outer",
        )

        # 1. Unchanged active stations: keep valid_from, update counters in place.
        unchanged = joined.filter(
            F.col("o.station").isNotNull()
            & F.col("n.station").isNotNull()
            & (F.col("o._old_sig") == F.col("n._new_sig"))
        ).select(
            F.col("n.station").alias("station"),
            F.col("n.lat").alias("lat"),
            F.col("n.lon").alias("lon"),
            F.col("n.elev").alias("elev"),
            F.col("n.median_discharge").alias("median_discharge"),
            F.col("n.p90_discharge").alias("p90_discharge"),
            F.col("n.p95_discharge").alias("p95_discharge"),
            F.col("n.p99_discharge").alias("p99_discharge"),
            F.col("n.max_discharge").alias("max_discharge"),
            F.col("n.mean_discharge").alias("mean_discharge"),
            F.col("n.obs_count").alias("obs_count"),
            F.col("o.valid_from").alias("valid_from"),
            null_date.alias("valid_to"),
            F.lit(True).alias("is_current"),
        )

        # 2. Changed or removed stations: close previous active row.
        closed_now = joined.filter(
            F.col("o.station").isNotNull()
            & (F.col("n.station").isNull() | (F.col("o._old_sig") != F.col("n._new_sig")))
        ).select(
            F.col("o.station").alias("station"),
            F.col("o.lat").alias("lat"),
            F.col("o.lon").alias("lon"),
            F.col("o.elev").alias("elev"),
            F.col("o.median_discharge").alias("median_discharge"),
            F.col("o.p90_discharge").alias("p90_discharge"),
            F.col("o.p95_discharge").alias("p95_discharge"),
            F.col("o.p99_discharge").alias("p99_discharge"),
            F.col("o.max_discharge").alias("max_discharge"),
            F.col("o.mean_discharge").alias("mean_discharge"),
            F.col("o.obs_count").alias("obs_count"),
            F.col("o.valid_from").alias("valid_from"),
            F.when(F.col("o.valid_from") < run_date_col, F.date_sub(run_date_col, 1))
            .otherwise(run_date_col)
            .alias("valid_to"),
            F.lit(False).alias("is_current"),
        )

        # 3. Changed or brand-new stations: open new active row.
        opened_now = joined.filter(
            F.col("n.station").isNotNull()
            & (F.col("o.station").isNull() | (F.col("o._old_sig") != F.col("n._new_sig")))
        ).select(
            F.col("n.station").alias("station"),
            F.col("n.lat").alias("lat"),
            F.col("n.lon").alias("lon"),
            F.col("n.elev").alias("elev"),
            F.col("n.median_discharge").alias("median_discharge"),
            F.col("n.p90_discharge").alias("p90_discharge"),
            F.col("n.p95_discharge").alias("p95_discharge"),
            F.col("n.p99_discharge").alias("p99_discharge"),
            F.col("n.max_discharge").alias("max_discharge"),
            F.col("n.mean_discharge").alias("mean_discharge"),
            F.col("n.obs_count").alias("obs_count"),
            run_date_col.alias("valid_from"),
            null_date.alias("valid_to"),
            F.lit(True).alias("is_current"),
        )

        final_all = (
            history_closed.unionByName(closed_now)
            .unionByName(unchanged)
            .unionByName(opened_now)
            .cache()
        )
        final_all.write.mode("overwrite").parquet(target_path)
        active_out = final_all.filter(F.col("is_current") == True).cache()  # noqa: E712
        final_all.unpersist()
        return active_out
    finally:
        delete_prefix(s3_client, bucket, THRESHOLDS_STAGE_PREFIX)


def _has_cli_arg(name: str) -> bool:
    prefix = f"--{name}"
    return any(a == prefix or a.startswith(f"{prefix}=") for a in sys.argv[1:])


def _parse_bool(value: str | None) -> bool:
    return str(value or "").strip().strip('"').lower() in ("true", "1", "yes")


def prefix_has_objects(s3_client, bucket: str, prefix: str) -> bool:
    resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def read_watermark(s3_client, bucket: str) -> dict | None:
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=WATERMARK_KEY)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except s3_client.exceptions.NoSuchKey:
        return None


def haversine_km(lat1, lon1, lat2, lon2):
    r_km = F.lit(6371.0)
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (
        F.pow(F.sin(dlat / 2.0), 2)
        + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(dlon / 2.0), 2)
    )
    return F.lit(2.0) * r_km * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def main() -> None:
    optional_args = [a for a in ("FORCE_FULL_REFRESH",) if _has_cli_arg(a)]
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_NAME", *optional_args])
    bucket = args["BUCKET_NAME"]
    force_full_flag = _parse_bool(args.get("FORCE_FULL_REFRESH"))
    run_ts = datetime.now(timezone.utc).isoformat()

    sc = SparkContext()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    job = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)
    s3_client = boto3.client("s3")

    wm = read_watermark(s3_client, bucket)
    wm_full = bool((wm or {}).get("full_refresh", False))
    updated_years = [int(y) for y in (wm or {}).get("updated_years", [])]
    gold_daily_exists = prefix_has_objects(s3_client, bucket, "gold/daily_flood_risk/")
    rebuild_all_years = force_full_flag or wm is None or wm_full or not gold_daily_exists

    print(
        json.dumps(
            {
                "mode": "full_refresh" if rebuild_all_years else "incremental",
                "updated_years": updated_years,
                "wm_full": wm_full,
                "force_full_flag": force_full_flag,
            }
        )
    )

    obs = spark.read.parquet(f"s3://{bucket}/silver/daily_observations/").cache()

    # 1. Gold: station_thresholds (SCD Type 2 history) + JSON lookup for Lambda 2 (active rows only)
    run_date_str = run_ts[:10]
    if rebuild_all_years or updated_years or not prefix_has_objects(s3_client, bucket, "gold/station_thresholds/"):
        thresholds_snapshot = obs.groupBy("station", "lat", "lon", "elev").agg(
            F.expr("percentile_approx(river_discharge, 0.50, 10000)").alias("median_discharge"),
            F.expr("percentile_approx(river_discharge, 0.90, 10000)").alias("p90_discharge"),
            F.expr("percentile_approx(river_discharge, 0.95, 10000)").alias("p95_discharge"),
            F.expr("percentile_approx(river_discharge, 0.99, 10000)").alias("p99_discharge"),
            F.max("river_discharge").alias("max_discharge"),
            F.avg("river_discharge").alias("mean_discharge"),
            F.count("*").alias("obs_count"),
        )
        thresholds = apply_scd2_thresholds(spark, s3_client, bucket, thresholds_snapshot, run_date_str)

        threshold_lookup = {}
        for row in thresholds.collect():
            threshold_lookup[row["station"]] = {
                "lat": round(float(row["lat"]), 5),
                "lon": round(float(row["lon"]), 5),
                "elev": float(row["elev"]),
                "median": round(float(row["median_discharge"]), 4),
                "p90": round(float(row["p90_discharge"]), 4),
                "p95": round(float(row["p95_discharge"]), 4),
                "p99": round(float(row["p99_discharge"]), 4),
                "max": round(float(row["max_discharge"]), 4),
                "valid_from": str(row["valid_from"]),
            }

        s3_client.put_object(
            Bucket=bucket,
            Key="gold/station_thresholds.json",
            Body=json.dumps(
                {"generated_at": run_ts, "stations": threshold_lookup}, indent=2
            ).encode("utf-8"),
            ContentType="application/json",
        )
    else:
        existing_thresholds = spark.read.parquet(f"s3://{bucket}/gold/station_thresholds/")
        thresholds = (
            existing_thresholds.filter(F.col("is_current") == True)  # noqa: E712
            if "is_current" in existing_thresholds.columns
            else existing_thresholds
        )

    # 2. Gold: daily_flood_risk (partitioned by year= — overwrite ONLY touched years in incremental mode)
    w_rain = Window.partitionBy("station").orderBy("date").rowsBetween(-2, 0)
    daily_risk = (
        obs.join(
            thresholds.select("station", "median_discharge", "p90_discharge", "p95_discharge", "p99_discharge"),
            on="station",
            how="inner",
        )
        .withColumn("rain_3d", F.sum(F.coalesce(F.col("precipitation_sum"), F.lit(0.0))).over(w_rain))
        .withColumn(
            "flow_ratio",
            F.when(F.col("median_discharge") > 0, F.col("river_discharge") / F.col("median_discharge")).otherwise(
                F.lit(None)
            ),
        )
        .withColumn(
            "risk_level",
            F.when(F.col("river_discharge") >= F.col("p99_discharge"), F.lit("Extreme"))
            .when(F.col("river_discharge") >= F.col("p95_discharge"), F.lit("Warning"))
            .when(F.col("river_discharge") >= F.col("p90_discharge"), F.lit("Watch"))
            .otherwise(F.lit("Normal")),
        )
        .withColumn("is_p95_plus", F.col("river_discharge") >= F.col("p95_discharge"))
        .withColumn("is_p99_plus", F.col("river_discharge") >= F.col("p99_discharge"))
        .select(
            "station",
            "date",
            "year",
            "month",
            "lat",
            "lon",
            "elev",
            "precipitation_sum",
            "rain_sum",
            "rain_3d",
            "temperature_2m_max",
            "temperature_2m_min",
            "temperature_2m_mean",
            "river_discharge",
            "median_discharge",
            "p90_discharge",
            "p95_discharge",
            "p99_discharge",
            "flow_ratio",
            "risk_level",
            "is_p95_plus",
            "is_p99_plus",
            "source_layer",
        )
    )

    if rebuild_all_years:
        daily_risk.write.mode("overwrite").partitionBy("year").parquet(
            f"s3://{bucket}/gold/daily_flood_risk/"
        )
    elif updated_years:
        # Dynamic partition overwrite replaces ONLY the year= folders in updated_years.
        daily_risk.filter(F.col("year").isin(updated_years)).write.mode("overwrite").partitionBy("year").parquet(
            f"s3://{bucket}/gold/daily_flood_risk/"
        )
    else:
        print(json.dumps({"message": "No updated years; gold/daily_flood_risk/ untouched."}))

    # 3. Gold: lag_summary (40 rows: 0d-3d lag correlations per station)
    if rebuild_all_years or updated_years or not prefix_has_objects(s3_client, bucket, "gold/lag_summary/"):
        w_lag = Window.partitionBy("station").orderBy("date")
        lag_frames = []
        for lag_d in (0, 1, 2, 3):
            lagged = (
                obs.withColumn("lagged_rain", F.lag("precipitation_sum", lag_d).over(w_lag))
                .filter(F.col("lagged_rain").isNotNull() & F.col("river_discharge").isNotNull())
                .groupBy("station")
                .agg(
                    F.corr("lagged_rain", "river_discharge").alias("pearson_corr"),
                    F.count("*").alias("n_pairs"),
                )
                .withColumn("lag_days", F.lit(lag_d))
            )
            lag_frames.append(lagged)

        lag_all = lag_frames[0]
        for lf in lag_frames[1:]:
            lag_all = lag_all.unionByName(lf)

        w_best = Window.partitionBy("station").orderBy(F.col("pearson_corr").desc_nulls_last())
        lag_summary = (
            lag_all.withColumn("_rn", F.row_number().over(w_best))
            .withColumn("is_best_lag", F.col("_rn") == 1)
            .drop("_rn")
            .select("station", "lag_days", "pearson_corr", "n_pairs", "is_best_lag")
        )
        lag_summary.write.mode("overwrite").parquet(f"s3://{bucket}/gold/lag_summary/")

    # 4. Gold: gdacs_matches (date overlap + Haversine distance <= 250 km)
    if prefix_has_objects(s3_client, bucket, "silver/gdacs_events/"):
        gdacs = spark.read.parquet(f"s3://{bucket}/silver/gdacs_events/")
        gdacs_matches = (
            gdacs.alias("g")
            .join(
                daily_risk.alias("r"),
                (F.col("r.date") >= F.col("g.from_date")) & (F.col("r.date") <= F.col("g.to_date")),
                how="inner",
            )
            .withColumn(
                "distance_km",
                haversine_km(F.col("g.lat"), F.col("g.lon"), F.col("r.lat"), F.col("r.lon")),
            )
            .filter(F.col("distance_km").isNull() | (F.col("distance_km") <= 250.0))
            .select(
                F.col("g.event_id").alias("event_id"),
                F.col("g.name").alias("event_name"),
                F.col("g.alert").alias("gdacs_alert"),
                F.col("g.from_date").alias("from_date"),
                F.col("g.to_date").alias("to_date"),
                F.col("r.station").alias("station"),
                F.col("r.date").alias("obs_date"),
                F.col("r.river_discharge").alias("river_discharge"),
                F.col("r.flow_ratio").alias("flow_ratio"),
                F.col("r.risk_level").alias("obs_risk_level"),
                F.round(F.col("distance_km"), 2).alias("distance_km"),
            )
        )
        gdacs_matches.write.mode("overwrite").parquet(f"s3://{bucket}/gold/gdacs_matches/")

    # 5. Gold: data_quality summary
    if prefix_has_objects(s3_client, bucket, "silver/data_quality_metrics/"):
        dq = spark.read.parquet(f"s3://{bucket}/silver/data_quality_metrics/")
        dq.write.mode("overwrite").parquet(f"s3://{bucket}/gold/data_quality/")

    obs.unpersist()
    job.commit()


if __name__ == "__main__":
    main()
