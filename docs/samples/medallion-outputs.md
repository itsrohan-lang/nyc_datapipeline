# Sample Bronze / Silver / Gold output

Sampled from the archived lake at `gs://nyc_taxi_51124112026/medallion` after `composer_hitl_20261130a`.

## Bronze — `bronze/brz_trips`

Raw TLC rows with light standardization and lineage. Values below are copied from one archived Parquet file.

| VendorID | tpep_pickup_datetime | tpep_dropoff_datetime | PULocationID | DOLocationID | trip_distance | fare_amount | total_amount | source_file |
|---:|---|---|---:|---:|---:|---:|---:|---|
| 1 | 2019-02-01 00:59:04 | 2019-02-01 01:07:27 | 48 | 234 | 2.1 | 9.0 | 12.3 | `.../yellow_tripdata_2019-02.parquet` |
| 1 | 2019-02-01 00:33:09 | 2019-02-01 01:03:58 | 230 | 93 | 9.8 | 32.0 | 33.3 | `.../yellow_tripdata_2019-02.parquet` |

Columns include `VendorID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `PULocationID`, `DOLocationID`, `passenger_count`, `trip_distance`, `payment_type`, `fare_amount`, `tip_amount`, `total_amount`, `source_file`, `ingested_at`.

## Silver — `silver/slv_trips/pickup_date=2024-01-01`

Typed, validated, de-duplicated trips. `trip_id` is a deterministic hash of the natural key; rejected rows are counted by filter in the run report.

| vendor_id | pickup_at | dropoff_at | pickup_location_id | dropoff_location_id | trip_distance_miles | fare_amount | tip_amount | total_amount | trip_duration_minutes | trip_id (prefix) |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| 2 | 2024-01-01 07:49:35 | 2024-01-01 08:21:58 | 42 | 1 | 26.41 | 116.1 | 40.55 | 175.7 | 32.3833 | `001d3c73…` |
| 1 | 2024-01-01 20:53:01 | 2024-01-01 20:59:05 | 161 | 162 | 0.8 | 7.2 | 3.05 | 15.25 | 6.0667 | `0027b336…` |

## Gold dimension — `gold/gld_dim_taxi_zones`

| location_id | borough | zone | service_zone |
|---:|---|---|---|
| 1 | EWR | Newark Airport | EWR |
| 2 | Queens | Jamaica Bay | Boro Zone |
| 3 | Bronx | Allerton/Pelham Gardens | Boro Zone |
| 4 | Manhattan | Alphabet City | Yellow Zone |
| 5 | Staten Island | Arden Heights | Boro Zone |

265 zones total.

## Gold fact — `gold/gld_fact_trips` (after promotion)

Business-ready fact with zone enrichment and computed `tip_percentage`. After the repartitioning fix, each `pickup_date` directory is written as one file rather than dozens.

| trip_id (prefix) | pickup_at | dropoff_at | vendor_id | trip_distance_miles | pickup_borough | pickup_zone | dropoff_borough | dropoff_zone | tip_percentage |
|---|---|---|---:|---:|---|---|---|---|---:|
| `000dfb27…` | 2024-01-01 01:32:31 | 2024-01-01 01:41:09 | 2 | 1.99 | Manhattan | Upper West Side North | Manhattan | Clinton East | 0.0 |
| `000f90a3…` | 2024-01-01 02:03:20 | 2024-01-01 02:21:18 | 1 | 3.0 | Manhattan | West Chelsea/Hudson Yards | Manhattan | East Village | 25.88 |
| `00593d10…` | 2024-01-01 08:15:40 | 2024-01-01 08:41:44 | 2 | 20.53 | Queens | JFK Airport | Bronx | University Heights/Morris Heights | 0.0 |

Counts for the validated run: Bronze `333,893,272`, in-scope Bronze `333,891,615`, Silver `331,089,322`, Gold `331,089,322`, zones `265`, `94` months.
