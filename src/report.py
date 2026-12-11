"""Small JSON run-report artifacts used by failure triage and future agents.

The Spark jobs write partial artifacts (source schemas, Silver rejection counts) and
validate.py merges them into reports/<run_id>/report.json.  All I/O goes through the
Hadoop FileSystem so the same code works on local disks and GCS.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SOURCE_COLUMNS_FILE = "source_columns.json"
REJECTIONS_FILE = "silver_rejections.json"
REPORT_FILE = "report.json"

# Deterministic gates. An agent may explain a failure, but only this code decides pass/fail.
QUALITY_LIMITS = {
    "min_keep_ratio": 0.90,
    "max_rejection_rate": 0.10,
    "min_gold_zones": 1,
    "min_months": 1,
}


def report_dir(lake_root: str, run_id: str) -> str:
    """Return the per-run report directory URI under the lake root."""
    return f"{lake_root.rstrip('/')}/reports/{run_id}"


def artifact_path(lake_root: str, run_id: str, name: str) -> str:
    """Return the URI for a named JSON artifact inside a run's report directory."""
    return f"{report_dir(lake_root, run_id)}/{name}"


def _write_json(spark: SparkSession, path: str, payload: dict) -> None:
    """Write one JSON object without needing a local staging file on GCS."""
    encoded = bytearray(json.dumps(payload, indent=2, sort_keys=True, default=str).encode("utf-8"))
    fs_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = fs_path.getFileSystem(spark._jsc.hadoopConfiguration())
    parent = fs_path.getParent()
    if not fs.exists(parent):
        fs.mkdirs(parent)
    stream = fs.create(fs_path, True)
    try:
        stream.write(encoded)
    finally:
        stream.close()


def _read_json(spark: SparkSession, path: str) -> dict:
    """Read a JSON artifact via Hadoop FS, returning {} if missing."""
    fs_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = fs_path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(fs_path):
        return {}
    rows = spark.read.option("multiline", "true").json(path).collect()
    return rows[0].asDict() if rows else {}


def typed_trip_columns(bronze: DataFrame) -> DataFrame:
    """Canonical column names used by both Silver and the rejection counter."""
    return bronze.select(
        F.col("VendorID").cast("int").alias("vendor_id"),
        F.to_timestamp("tpep_pickup_datetime").alias("pickup_at"),
        F.to_timestamp("tpep_dropoff_datetime").alias("dropoff_at"),
        F.col("PULocationID").cast("int").alias("pickup_location_id"),
        F.col("DOLocationID").cast("int").alias("dropoff_location_id"),
        F.col("passenger_count").cast("int").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance_miles"),
        F.col("payment_type").cast("int").alias("payment_type_id"),
        F.col("fare_amount").cast("double").alias("fare_amount"),
        F.col("tip_amount").cast("double").alias("tip_amount"),
        F.col("total_amount").cast("double").alias("total_amount"),
        "source_file",
        "ingested_at",
    )


def trip_rejection_conditions(min_pickup: str, max_pickup: str | None):
    """Ordered (name, bad-row condition) pairs. A row is counted in the first filter it fails."""
    upper = F.lit(max_pickup).cast("timestamp") if max_pickup else F.date_add(F.current_date(), 1).cast("timestamp")
    return [
        ("missing_timestamps", F.col("pickup_at").isNull() | F.col("dropoff_at").isNull()),
        ("negative_duration", F.col("dropoff_at") < F.col("pickup_at")),
        ("invalid_distance", F.col("trip_distance_miles").isNull() | (F.col("trip_distance_miles") < 0)),
        (
            "pickup_out_of_range",
            (F.col("pickup_at") < F.lit(min_pickup).cast("timestamp")) | (F.col("pickup_at") >= upper),
        ),
    ]


def trip_id_column():
    """The same deterministic key Silver uses for dropDuplicates."""
    return F.sha2(
        F.concat_ws(
            "|",
            F.col("pickup_at"),
            F.col("dropoff_at"),
            F.col("pickup_location_id"),
            F.col("dropoff_location_id"),
            F.col("vendor_id"),
            F.col("source_file"),
        ),
        256,
    )


def _plain_path(value: str) -> str:
    """Normalize Hadoop's file:/ URIs to plain local paths; leave gs:// URIs alone."""
    if value.startswith("file:"):
        value = value[5:]
        while value.startswith("//"):
            value = value[1:]
    return value


def _file_key(name: str, root: str | None) -> str:
    """Stable, human-readable key: path relative to the source root when possible."""
    name = _plain_path(name)
    root = _plain_path(root) if root else None
    if root and name.startswith(root):
        return name[len(root):].lstrip("/")
    return Path(name).name


def collect_source_columns(spark: SparkSession, files: list[str], root: str | None = None) -> dict[str, list[str]]:
    """Read schemas only; no data is scanned."""
    return {_file_key(name, root): spark.read.parquet(name).columns for name in sorted(files)}


def write_source_columns(spark: SparkSession, lake_root: str, run_id: str, files: list[str], root: str | None = None) -> None:
    """Persist per-file source column names to source_columns.json for schema-drift auditing."""
    payload = collect_source_columns(spark, files, root)
    _write_json(spark, artifact_path(lake_root, run_id, SOURCE_COLUMNS_FILE), payload)


def write_silver_rejections(
    spark: SparkSession,
    lake_root: str,
    run_id: str,
    bronze: DataFrame,
    min_pickup: str,
    max_pickup: str | None,
) -> None:
    """Count rows rejected by each Silver filter in one aggregation (first failing filter wins)."""
    typed = typed_trip_columns(bronze)
    conditions = trip_rejection_conditions(min_pickup, max_pickup)
    survived = F.lit(True)
    aggregates = []
    for name, condition in conditions:
        aggregates.append(F.sum(F.when(survived & condition, 1).otherwise(0)).alias(name))
        survived = survived & ~condition
    row = typed.agg(*aggregates).first()
    counts = {name: int(row[name] or 0) for name, _ in conditions}
    _write_json(spark, artifact_path(lake_root, run_id, REJECTIONS_FILE), counts)


def quality_metrics(
    counts: dict[str, int],
    keep_ratio: float,
    silver_rejections: dict[str, int],
    counts_by_month: dict[str, int],
    limits: dict[str, float] | None = None,
) -> dict:
    """Compute gate inputs from counts only. No LLM, raw rows or human input involved."""
    cfg = dict(QUALITY_LIMITS)
    cfg.update(limits or {})
    in_scope = counts.get("bronze_trips_in_scope", counts.get("bronze_trips", 0))
    rejected = sum(int(value or 0) for value in silver_rejections.values())
    rejection_rate = rejected / in_scope if in_scope else 1.0
    non_empty = (
        counts.get("bronze_trips", 0) > 0
        and counts.get("silver_trips", 0) > 0
        and counts.get("gold_trips", 0) > 0
        and counts.get("gold_zones", 0) >= cfg["min_gold_zones"]
    )
    checks = [
        {"name": "non_empty_outputs", "passed": non_empty, "detail": counts},
        {
            "name": "keep_ratio",
            "passed": keep_ratio >= cfg["min_keep_ratio"],
            "detail": {"keep_ratio": round(keep_ratio, 6), "minimum": cfg["min_keep_ratio"]},
        },
        {
            "name": "rejection_rate",
            "passed": rejection_rate <= cfg["max_rejection_rate"],
            "detail": {"rejection_rate": round(rejection_rate, 6), "maximum": cfg["max_rejection_rate"]},
        },
        {
            "name": "months_present",
            "passed": len(counts_by_month) >= cfg["min_months"],
            "detail": {"months": len(counts_by_month), "minimum": cfg["min_months"]},
        },
    ]
    failed = [check["name"] for check in checks if not check["passed"]]
    return {
        "limits": cfg,
        "rejection_rate": round(rejection_rate, 6),
        "silver_rejections_total": rejected,
        "months": len(counts_by_month),
        "checks": checks,
        "gate": {"passed": not failed, "failed_checks": failed},
    }


def monthly_counts(gold_trips: DataFrame) -> dict[str, int]:
    """Compute sorted YYYY-MM trip counts from Gold trips when not already precomputed."""
    rows = (
        gold_trips.select(F.date_format("pickup_at", "yyyy-MM").alias("month"))
        .groupBy("month")
        .count()
        .collect()
    )
    return {row["month"]: int(row["count"]) for row in sorted(rows, key=lambda row: row["month"])}


def write_final_report(
    spark: SparkSession,
    *,
    lake_root: str,
    run_id: str,
    counts: dict[str, int],
    keep_ratio: float,
    git_sha: str,
    project_id: str,
    region: str,
    cluster_name: str,
    medallion_job_id: str,
    validate_job_id: str = "",
    gold_trips: DataFrame | None = None,
    gold_stage: dict | None = None,
    counts_by_month: dict[str, int] | None = None,
) -> dict:
    """Merge partial Bronze/Silver artifacts with validation metrics and write report.json."""
    report_path = artifact_path(lake_root, run_id, REPORT_FILE)
    root = lake_root.rstrip("/")
    rejections = _read_json(spark, artifact_path(lake_root, run_id, REJECTIONS_FILE))
    source_columns = _read_json(spark, artifact_path(lake_root, run_id, SOURCE_COLUMNS_FILE))
    if counts_by_month is None:
        counts_by_month = monthly_counts(gold_trips or spark.read.parquet(f"{root}/gold/gld_fact_trips"))
    payload = {
        "run_id": run_id,
        "status": "validated",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "git_sha": git_sha,
        "counts": counts,
        "keep_ratio": round(keep_ratio, 6),
        "counts_by_month": counts_by_month,
        "silver_rejections": rejections,
        "source_columns": source_columns,
        "quality_metrics": quality_metrics(counts, keep_ratio, rejections, counts_by_month),
        "gold_stage": gold_stage or {},
        "dataproc": {
            "project_id": project_id,
            "region": region,
            "cluster_name": cluster_name,
            "jobs": {"medallion": medallion_job_id, "validate": validate_job_id},
        },
    }
    _write_json(spark, report_path, payload)
    return payload
