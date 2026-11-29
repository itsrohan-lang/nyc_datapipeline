import json
from datetime import datetime
from pathlib import Path

import bronze
import common
import report


def _bronze_rows(rows):
    cols = [
        "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
        "passenger_count", "trip_distance", "payment_type", "fare_amount", "tip_amount", "total_amount",
        "source_file", "ingested_at",
    ]
    return cols, rows


def test_source_columns_artifact_uses_relative_paths(spark, tmp_path):
    lake_root = str(tmp_path / "lake")
    source = tmp_path / "yellow"
    spark.createDataFrame(
        [(1, datetime(2024, 1, 5), datetime(2024, 1, 5, 0, 30), 1, 2, 1.0, 2.0, 1, 10.0, 1.0, 12.0)],
        [
            "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
            "passenger_count", "trip_distance", "payment_type", "fare_amount", "tip_amount", "total_amount",
        ],
    ).write.parquet(str(source / "year=2024/month=01"))

    files = bronze.list_parquet_files(spark, str(source))
    report.write_source_columns(spark, lake_root, "test", files, root=str(source))

    payload = report._read_json(spark, report.artifact_path(lake_root, "test", report.SOURCE_COLUMNS_FILE))
    keys = [key for key in payload if key != "_SUCCESS"]
    assert len(keys) == 2  # Spark writes one part file per shuffle partition in local mode
    assert all(key.startswith("year=2024/month=01/part-") for key in keys)
    assert "VendorID" in payload[keys[0]]


def test_silver_rejections_count_first_failing_filter(spark, tmp_path):
    lake_root = str(tmp_path / "lake")
    cols, rows = _bronze_rows([
        (1, None, datetime(2024, 1, 5, 1), 1, 2, 1.0, 2.0, 1, 10.0, 1.0, 12.0, "f", datetime(2026, 1, 1)),
        (1, datetime(2024, 1, 5, 1), datetime(2024, 1, 5), 1, 2, 1.0, 2.0, 1, 10.0, 1.0, 12.0, "f", datetime(2026, 1, 1)),
        (1, datetime(2024, 1, 5), datetime(2024, 1, 5, 1), 1, 2, 1.0, None, 1, 10.0, 1.0, 12.0, "f", datetime(2026, 1, 1)),
        (1, datetime(2001, 1, 5), datetime(2001, 1, 5, 1), 1, 2, 1.0, 2.0, 1, 10.0, 1.0, 12.0, "f", datetime(2026, 1, 1)),
        (1, datetime(2024, 1, 5), datetime(2024, 1, 5, 1), 1, 2, 1.0, 2.0, 1, 10.0, 1.0, 12.0, "f", datetime(2026, 1, 1)),
    ])
    bronze_df = spark.createDataFrame(rows, cols)

    report.write_silver_rejections(spark, lake_root, "test", bronze_df, "2019-01-01", None)
    counts = report._read_json(spark, report.artifact_path(lake_root, "test", report.REJECTIONS_FILE))

    assert counts["missing_timestamps"] == 1
    assert counts["negative_duration"] == 1
    assert counts["invalid_distance"] == 1
    assert counts["pickup_out_of_range"] == 1


def test_final_report_contains_counts_columns_jobs_and_git_sha(spark, tmp_path):
    lake_root = str(tmp_path / "lake")
    paths = common.LakePaths.from_root(lake_root)
    spark.createDataFrame(
        [(datetime(2024, 1, 5),), (datetime(2024, 2, 5),)],
        ["pickup_at"],
    ).write.parquet(paths.gld_trips)

    payload = report.write_final_report(
        spark,
        lake_root=lake_root,
        run_id="test",
        counts={"bronze_trips": 5, "silver_trips": 4, "gold_trips": 4, "gold_zones": 2},
        keep_ratio=0.8,
        git_sha="abc123",
        project_id="project",
        region="asia-south1",
        cluster_name="cluster",
        medallion_job_id="medallion",
        validate_job_id="validate",
    )

    saved = json.loads(Path(report.artifact_path(lake_root, "test", report.REPORT_FILE)).read_text())
    assert saved == payload
    assert saved["counts_by_month"] == {"2024-01": 1, "2024-02": 1}
    assert saved["git_sha"] == "abc123"
    assert saved["dataproc"]["jobs"] == {"medallion": "medallion", "validate": "validate"}
    assert saved["keep_ratio"] == 0.8
    assert saved["quality_metrics"]["gate"]["failed_checks"] == ["keep_ratio"]
    assert saved["gold_stage"] == {}


def test_final_report_accepts_precomputed_month_counts(spark, tmp_path):
    lake_root = str(tmp_path / "lake")
    payload = report.write_final_report(
        spark,
        lake_root=lake_root,
        run_id="test",
        counts={"bronze_trips": 5, "silver_trips": 4, "gold_trips": 4, "gold_zones": 2},
        keep_ratio=0.8,
        git_sha="abc123",
        project_id="project",
        region="asia-south1",
        cluster_name="cluster",
        medallion_job_id="medallion",
        counts_by_month={"2024-01": 4},
    )
    assert payload["counts_by_month"] == {"2024-01": 4}


def test_quality_metrics_gate_uses_only_counts():
    metrics = report.quality_metrics(
        counts={"bronze_trips": 100, "silver_trips": 95, "gold_trips": 95, "gold_zones": 3},
        keep_ratio=0.95,
        silver_rejections={"invalid_distance": 4, "missing_timestamps": 1},
        counts_by_month={"2025-01": 95},
    )
    assert metrics["gate"] == {"passed": True, "failed_checks": []}
    assert metrics["rejection_rate"] == 0.05
    assert metrics["silver_rejections_total"] == 5

    bad = report.quality_metrics(
        counts={"bronze_trips": 100, "silver_trips": 50, "gold_trips": 50, "gold_zones": 0},
        keep_ratio=0.5,
        silver_rejections={"invalid_distance": 50},
        counts_by_month={},
    )
    assert bad["gate"]["passed"] is False
    assert set(bad["gate"]["failed_checks"]) == {
        "non_empty_outputs", "keep_ratio", "rejection_rate", "months_present",
    }
