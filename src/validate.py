"""Row-count sanity checks on Bronze / Silver / Gold. Exits non-zero (job fails) on any problem."""
from __future__ import annotations

DEFAULT_LAKE_ROOT = "gs://nyc_taxi_51124112026/medallion"


def evaluate(counts: dict[str, int], min_keep: float = 0.90) -> float:
    """Raise ValueError when the counts look wrong; return the Silver/Bronze keep ratio."""
    bronze_key = "bronze_trips_in_scope" if "bronze_trips_in_scope" in counts else "bronze_trips"
    if counts[bronze_key] == 0 or counts["gold_zones"] == 0:
        raise ValueError(f"Empty Bronze trips or zone dimension: {counts}")
    if counts["gold_trips"] != counts["silver_trips"]:
        raise ValueError(f"Gold should match Silver (left joins only): {counts}")
    keep = counts["silver_trips"] / counts[bronze_key]
    if keep < min_keep:
        raise ValueError(f"Silver kept only {keep:.1%} of Bronze rows (minimum {min_keep:.0%}): {counts}")
    return keep


def build_parser():
    """Validate-only CLI. base_parser already defines --gold-stage; do not add it twice."""
    from common import base_parser

    parser = base_parser("Validate medallion output")
    parser.set_defaults(lake_root=DEFAULT_LAKE_ROOT)
    parser.add_argument("--min-keep-ratio", type=float, default=0.90)
    parser.add_argument("--validate-job-id", default="", help="Dataproc job id for this validation job")
    return parser


def main(argv=None) -> None:
    """Verify _SUCCESS markers, validate row-count invariants, and write reports/<run_id>/report.json."""
    import report
    from common import LakePaths, get_spark

    args = build_parser().parse_args(argv)

    spark = get_spark("nyc-taxi-validate")
    try:
        from pyspark.sql import functions as F

        paths = LakePaths.from_root(args.lake_root)
        gold_trips_path = paths.gld_trips_stage if args.gold_stage else paths.gld_trips
        gold_zones_path = paths.gld_zones_stage if args.gold_stage else paths.gld_zones
        gold_stage = (
            {"trips": gold_trips_path, "zones": gold_zones_path} if args.gold_stage else None
        )
        fs_path = spark._jvm.org.apache.hadoop.fs.Path
        conf = spark._jsc.hadoopConfiguration()

        def assert_success(table_path: str) -> None:
            """Fail fast if a Spark job did not finish writing _SUCCESS."""
            marker = fs_path(f"{table_path}/_SUCCESS")
            if not marker.getFileSystem(conf).exists(marker):
                raise ValueError(f"{table_path} has no _SUCCESS marker: the Spark write did not finish")

        def count_rows(table_path: str) -> int:
            """Verify _SUCCESS and return Parquet row count."""
            assert_success(table_path)
            return spark.read.parquet(table_path).count()

        # One Bronze scan computes both totals; one Gold scan computes monthly
        # counts and the trip total, so validation does not reread billions of rows.
        assert_success(paths.brz_trips)
        lower = F.lit(args.min_pickup_date).cast("timestamp")
        upper = (
            F.lit(args.max_pickup_date).cast("timestamp")
            if args.max_pickup_date
            else F.date_add(F.current_date(), 1).cast("timestamp")
        )
        pickup = F.to_timestamp("tpep_pickup_datetime")
        bronze_row = (
            spark.read.parquet(paths.brz_trips)
            .select(F.when((pickup >= lower) & (pickup < upper), 1).otherwise(0).alias("in_scope"))
            .agg(F.count("*").alias("total"), F.sum("in_scope").alias("in_scope"))
            .first()
        )

        assert_success(gold_trips_path)
        counts_by_month = {
            row["month"]: int(row["n"])
            for row in spark.read.parquet(gold_trips_path)
            .select(F.date_format("pickup_at", "yyyy-MM").alias("month"))
            .groupBy("month")
            .agg(F.count("*").alias("n"))
            .collect()
        }

        counts = {
            "bronze_trips": int(bronze_row["total"]),
            "bronze_trips_in_scope": int(bronze_row["in_scope"] or 0),
            "silver_trips": count_rows(paths.slv_trips),
            "gold_trips": sum(counts_by_month.values()),
            "gold_zones": count_rows(gold_zones_path),
        }
        print(counts)
        keep = evaluate(counts, args.min_keep_ratio)
        print(f"OK: Silver kept {keep:.1%} of in-scope Bronze rows")
        report.write_final_report(
            spark,
            lake_root=args.lake_root,
            run_id=args.run_id,
            counts=counts,
            keep_ratio=keep,
            git_sha=args.git_sha,
            project_id=args.project_id,
            region=args.region,
            cluster_name=args.cluster_name,
            medallion_job_id=args.medallion_job_id,
            validate_job_id=args.validate_job_id,
            gold_stage=gold_stage,
            counts_by_month=counts_by_month,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
