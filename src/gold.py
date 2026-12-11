"""GOLD layer: business-ready zone dimension and analytics-ready trip fact.

Local:  spark-submit src/gold.py --lake-root ~/tlc/medallion
Note: the fact needs the Gold dimension, so --only fact requires an existing gld_dim_taxi_zones.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import LakePaths, base_parser, get_spark


def transform_zones(silver: DataFrame) -> DataFrame:
    """Fill missing zone labels with 'Unknown' for clean downstream Gold joins."""
    return silver.select(
        "location_id",
        F.coalesce("borough", F.lit("Unknown")).alias("borough"),
        F.coalesce("zone", F.lit("Unknown")).alias("zone"),
        F.coalesce("service_zone", F.lit("Unknown")).alias("service_zone"),
    )


def build_fact(silver_trips: DataFrame, gold_zones: DataFrame) -> DataFrame:
    """Enrich Silver trips with pickup/dropoff zone names (left joins preserve unmapped IDs) and tip_percentage."""
    return (
        silver_trips.alias("t")
        .join(gold_zones.alias("pu"), F.col("t.pickup_location_id") == F.col("pu.location_id"), "left")
        .join(gold_zones.alias("do"), F.col("t.dropoff_location_id") == F.col("do.location_id"), "left")
        .select(
            "t.trip_id", "t.pickup_date", "t.pickup_at", "t.dropoff_at", "t.vendor_id",
            "t.passenger_count", "t.trip_distance_miles", "t.trip_duration_minutes",
            "t.payment_type_id", "t.fare_amount", "t.tip_amount", "t.total_amount",
            F.col("pu.borough").alias("pickup_borough"),
            F.col("pu.zone").alias("pickup_zone"),
            F.col("do.borough").alias("dropoff_borough"),
            F.col("do.zone").alias("dropoff_zone"),
            F.round(
                # Guard division by zero/negative fares; invalid fares yield NULL tip_percentage.
                F.when(F.col("t.fare_amount") > 0, F.col("t.tip_amount") / F.col("t.fare_amount") * 100), 2
            ).alias("tip_percentage"),
        )
    )


def run(spark: SparkSession, args) -> None:
    """Build Gold dimension and/or fact tables (writing to *_stage when --gold-stage is set)."""
    paths = LakePaths.from_root(args.lake_root)
    staging = getattr(args, "gold_stage", False)
    zones_path = paths.gld_zones_stage if staging else paths.gld_zones
    trips_path = paths.gld_trips_stage if staging else paths.gld_trips
    if args.only in ("all", "dim"):
        transform_zones(spark.read.parquet(paths.slv_zones)).write.mode("overwrite").parquet(zones_path)
    if args.only in ("all", "fact"):
        fact = build_fact(spark.read.parquet(paths.slv_trips), spark.read.parquet(zones_path))
        # Hash-partition by pickup_date so every day is written by exactly one task.
        # The partitioned writer then emits one file per day instead of thousands of
        # tiny files, which keeps Gold promotion (a per-object copy) fast.
        fact.repartition(F.col("pickup_date")) \
            .write.option("partitionOverwriteMode", "static").mode("overwrite").partitionBy("pickup_date").parquet(trips_path)


def main(argv=None) -> None:
    """CLI entrypoint for standalone Gold job."""
    args = base_parser("Gold layer").parse_args(argv)
    spark = get_spark("nyc-taxi-gold")
    try:
        run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
