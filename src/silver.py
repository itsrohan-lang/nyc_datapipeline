"""SILVER layer: typed, validated, de-duplicated trips (fact) and taxi zones (dimension).

Local:  spark-submit src/silver.py --lake-root ~/tlc/medallion
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import report
from common import LakePaths, base_parser, get_spark


def transform_trips(bronze: DataFrame, min_pickup: str = "2019-01-01", max_pickup: str | None = None) -> DataFrame:
    """Apply the same ordered filters the report counts, then derive Silver columns."""
    surviving = report.typed_trip_columns(bronze)
    for _name, condition in report.trip_rejection_conditions(min_pickup, max_pickup):
        surviving = surviving.filter(~condition)
    return (
        surviving.withColumn("pickup_date", F.to_date("pickup_at"))
        .withColumn(
            "trip_duration_minutes",
            (F.unix_timestamp("dropoff_at") - F.unix_timestamp("pickup_at")) / F.lit(60.0),
        )
        .withColumn("trip_id", report.trip_id_column())
        .dropDuplicates(["trip_id"])
    )


def transform_zones(bronze: DataFrame) -> DataFrame:
    """Normalize Silver taxi zone columns, trim whitespace, and deduplicate by location_id."""
    return (
        bronze.select(
            F.col("LocationID").cast("int").alias("location_id"),
            F.trim("Borough").alias("borough"),
            F.trim("Zone").alias("zone"),
            F.trim("service_zone").alias("service_zone"),
        )
        .filter(F.col("location_id").isNotNull())
        .dropDuplicates(["location_id"])
    )


def _mark_complete(spark: SparkSession, table_path: str) -> None:
    """Write an explicit _SUCCESS marker because dynamic partition overwrite omits it."""
    path = spark._jvm.org.apache.hadoop.fs.Path(f"{table_path}/_SUCCESS")
    path.getFileSystem(spark._jsc.hadoopConfiguration()).create(path, True).close()


def _run_trips_in_batches(spark: SparkSession, paths: LakePaths, args) -> None:
    """Write Silver trips in pickup_date windows to bound single-node Dataproc memory and shuffle spill."""
    import datetime as dt

    bronze = spark.read.parquet(paths.brz_trips)
    report.write_silver_rejections(
        spark, paths.root, getattr(args, "run_id", "manual"), bronze,
        args.min_pickup_date, args.max_pickup_date,
    )
    min_pickup = dt.date.fromisoformat(args.min_pickup_date)
    max_pickup = (
        dt.date.fromisoformat(args.max_pickup_date) - dt.timedelta(days=1)
        if args.max_pickup_date
        else dt.datetime.now(dt.timezone.utc).date()
    )
    batch_size = max(1, int(getattr(args, "batch_days", 30)))

    start = min_pickup
    first = True
    while start <= max_pickup:
        end = min(start + dt.timedelta(days=batch_size - 1), max_pickup)
        # Rough prefilter on raw timestamp string/column reduces data before expensive transforms.
        raw = bronze.filter(
            (F.to_date(F.col("tpep_pickup_datetime")) >= F.lit(start.isoformat()))
            & (F.to_date(F.col("tpep_pickup_datetime")) <= F.lit(end.isoformat()))
        )
        batch_df = transform_trips(raw, args.min_pickup_date, args.max_pickup_date).filter(
            F.col("pickup_date").between(F.lit(start.isoformat()), F.lit(end.isoformat()))
        )
        writer = batch_df.write.option("maxRecordsPerFile", 250000).partitionBy("pickup_date")
        if first:
            # First batch wipes stale partitions cleanly, then removes _SUCCESS until the final batch finishes.
            writer.option("partitionOverwriteMode", "static").mode("overwrite").parquet(paths.slv_trips)
            marker = spark._jvm.org.apache.hadoop.fs.Path(f"{paths.slv_trips}/_SUCCESS")
            marker.getFileSystem(spark._jsc.hadoopConfiguration()).delete(marker, False)  # not complete until every batch is
            first = False
        else:
            # Subsequent batches only overwrite their own pickup_date partitions.
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
            writer.mode("overwrite").parquet(paths.slv_trips)
        start = end + dt.timedelta(days=1)
    _mark_complete(spark, paths.slv_trips)


def run(spark: SparkSession, args) -> None:
    """Execute Silver fact and/or dimension transforms according to --only."""
    paths = LakePaths.from_root(args.lake_root)
    if args.only in ("all", "fact"):
        _run_trips_in_batches(spark, paths, args)
    if args.only in ("all", "dim"):
        transform_zones(spark.read.parquet(paths.brz_zones)).write.mode("overwrite").parquet(paths.slv_zones)


def main(argv=None) -> None:
    """CLI entrypoint for standalone Silver job."""
    args = base_parser("Silver layer").parse_args(argv)
    spark = get_spark("nyc-taxi-silver")
    try:
        run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
