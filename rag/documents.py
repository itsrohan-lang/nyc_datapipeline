"""Build compact, high-signal LangChain Documents from BigQuery Gold tables and GCS run reports."""
from __future__ import annotations

import json
import re
from collections import defaultdict
from typing import Any

from langchain_core.documents import Document

from rag.config import RagConfig

DOCUMENT_EXTRA_FIELDS: dict[str, str] = {
    "doc_type": "STRING",
    "source": "STRING",
    "month": "STRING",
    "run_id": "STRING",
}

KNOWN_TRIP_COLUMNS = {
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "RatecodeID",
    "store_and_fwd_flag",
    "extra",
    "improvement_surcharge",
    "congestion_surcharge",
    "Airport_fee",
    "mileage_file_amount",
}


def _scrub_text(text: str) -> str:
    """Reuse agents.tools.scrub when available so report docs never carry secrets/PII."""
    try:
        from agents.tools import scrub

        return str(scrub(text))
    except ImportError:
        return text


def _metadata(
    *,
    doc_type: str,
    source: str,
    month: str = "",
    run_id: str = "",
) -> dict[str, str]:
    """Use non-None strings so BigQuery DataFrame uploads always infer STRING columns."""
    return {
        "doc_type": doc_type,
        "source": source,
        "month": month or "",
        "run_id": run_id or "",
    }


def _run_bq(bq_client: Any, cfg: RagConfig, sql: str) -> list[dict[str, Any]]:
    job = bq_client.query(sql, location=cfg.bq_location)
    return [dict(row.items()) for row in job.result()]


def _weighted_avg(numerator: float | None, denominator: float | None) -> float:
    if not denominator:
        return 0.0
    return float(numerator or 0.0) / float(denominator)


def build_dataset_overview_documents(bq_client: Any, cfg: RagConfig) -> list[Document]:
    """Build a single dataset-wide summary document covering totals, boroughs, and top corridors."""
    totals_rows = _run_bq(
        bq_client,
        cfg,
        f"""
        SELECT
          MIN(trip_month) AS min_month,
          MAX(trip_month) AS max_month,
          COUNT(DISTINCT trip_month) AS month_count,
          SUM(trip_count) AS total_trips,
          ROUND(SUM(total_revenue), 2) AS total_revenue,
          ROUND(SUM(total_fare), 2) AS total_fare,
          ROUND(SUM(total_tip), 2) AS total_tip,
          ROUND(SUM(total_distance_miles) / NULLIF(SUM(trip_count), 0), 2) AS avg_distance_miles,
          ROUND(SUM(total_duration_minutes) / NULLIF(SUM(trip_count), 0), 2) AS avg_duration_minutes,
          ROUND(SUM(total_fare) / NULLIF(SUM(trip_count), 0), 2) AS avg_fare_amount,
          ROUND(SUM(avg_tip_percentage * tip_pct_count) / NULLIF(SUM(tip_pct_count), 0), 2) AS avg_tip_percentage
        FROM `{cfg.summary_table_id}`
        """,
    )
    if not totals_rows or not totals_rows[0].get("total_trips"):
        return []
    t = totals_rows[0]

    borough_rows = _run_bq(
        bq_client,
        cfg,
        f"""
        SELECT
          pickup_borough,
          SUM(trip_count) AS trips,
          ROUND(SUM(total_revenue), 2) AS revenue,
          ROUND(SUM(avg_tip_percentage * tip_pct_count) / NULLIF(SUM(tip_pct_count), 0), 2) AS avg_tip_pct
        FROM `{cfg.summary_table_id}`
        GROUP BY 1
        ORDER BY trips DESC
        """,
    )
    corridor_rows = _run_bq(
        bq_client,
        cfg,
        f"""
        SELECT
          pickup_borough, pickup_zone, dropoff_borough, dropoff_zone,
          SUM(trip_count) AS trips,
          ROUND(SUM(total_revenue), 2) AS revenue,
          ROUND(SUM(total_fare) / NULLIF(SUM(trip_count), 0), 2) AS avg_fare
        FROM `{cfg.summary_table_id}`
        GROUP BY 1, 2, 3, 4
        ORDER BY trips DESC
        LIMIT 10
        """,
    )

    borough_lines = [
        f"- {r['pickup_borough']}: {int(r['trips']):,} trips, revenue ${float(r['revenue']):,.2f}, avg tip {float(r['avg_tip_pct'] or 0):.2f}%"
        for r in borough_rows
    ]
    corridor_lines = [
        f"- {r['pickup_borough']} ({r['pickup_zone']}) -> {r['dropoff_borough']} ({r['dropoff_zone']}): "
        f"{int(r['trips']):,} trips, avg fare ${float(r['avg_fare'] or 0):.2f}, revenue ${float(r['revenue']):,.2f}"
        for r in corridor_rows
    ]
    content = "\n".join([
        f"NYC Yellow Taxi Gold Dataset Overview ({t['min_month']} through {t['max_month']}, {t['month_count']} months)",
        (
            f"Total Gold trips: {int(t['total_trips']):,}; total revenue: ${float(t['total_revenue']):,.2f}; "
            f"total fare: ${float(t['total_fare']):,.2f}; total tips: ${float(t['total_tip']):,.2f}."
        ),
        (
            f"Overall averages: distance {float(t['avg_distance_miles'] or 0):.2f} miles, "
            f"duration {float(t['avg_duration_minutes'] or 0):.2f} minutes, "
            f"fare ${float(t['avg_fare_amount'] or 0):.2f}, tip {float(t['avg_tip_percentage'] or 0):.2f}%."
        ),
        "Pickup volume by borough:",
        *borough_lines,
        "Top 10 pickup-to-dropoff zone corridors across all months:",
        *corridor_lines,
    ])
    return [
        Document(
            page_content=content,
            metadata=_metadata(doc_type="gold_monthly_borough", source=cfg.summary_table_id),
        )
    ]


def build_yearly_summary_documents(bq_client: Any, cfg: RagConfig) -> list[Document]:
    """Build one annual Gold KPI summary document per pickup year."""
    rows = _run_bq(
        bq_client,
        cfg,
        f"""
        SELECT
          trip_year,
          pickup_borough,
          SUM(trip_count) AS trips,
          ROUND(SUM(total_revenue), 2) AS revenue,
          ROUND(SUM(total_fare), 2) AS fare,
          ROUND(SUM(total_tip), 2) AS tip,
          SUM(total_distance_miles) AS sum_dist,
          SUM(total_duration_minutes) AS sum_dur,
          SUM(avg_tip_percentage * tip_pct_count) AS sum_tip_pct,
          SUM(tip_pct_count) AS cnt_tip_pct
        FROM `{cfg.summary_table_id}`
        GROUP BY 1, 2
        ORDER BY trip_year, trips DESC
        """,
    )
    by_year: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_year[int(row["trip_year"])].append(row)

    docs: list[Document] = []
    for year, items in sorted(by_year.items()):
        total_trips = sum(int(i["trips"]) for i in items)
        total_rev = sum(float(i["revenue"] or 0) for i in items)
        total_fare = sum(float(i["fare"] or 0) for i in items)
        total_tip = sum(float(i["tip"] or 0) for i in items)
        avg_dist = _weighted_avg(sum(float(i["sum_dist"] or 0) for i in items), total_trips)
        avg_dur = _weighted_avg(sum(float(i["sum_dur"] or 0) for i in items), total_trips)
        avg_fare = _weighted_avg(total_fare, total_trips)
        avg_tip = _weighted_avg(
            sum(float(i["sum_tip_pct"] or 0) for i in items),
            sum(int(i["cnt_tip_pct"] or 0) for i in items),
        )
        borough_lines = [
            f"- {i['pickup_borough']}: {int(i['trips']):,} trips, revenue ${float(i['revenue'] or 0):,.2f}, "
            f"avg tip {_weighted_avg(i['sum_tip_pct'], i['cnt_tip_pct']):.2f}%"
            for i in items
        ]
        content = "\n".join([
            f"NYC Yellow Taxi Gold Annual Summary for {year}",
            f"Total trips in {year}: {total_trips:,}; revenue: ${total_rev:,.2f}; fares: ${total_fare:,.2f}; tips: ${total_tip:,.2f}.",
            (
                f"Weighted averages in {year}: distance {avg_dist:.2f} miles, duration {avg_dur:.2f} minutes, "
                f"fare ${avg_fare:.2f}, tip {avg_tip:.2f}%."
            ),
            f"Breakdown by pickup borough in {year}:",
            *borough_lines,
        ])
        docs.append(
            Document(
                page_content=content,
                metadata=_metadata(
                    doc_type="gold_monthly_borough",
                    source=cfg.summary_table_id,
                    month=str(year),
                ),
            )
        )
    return docs


def build_monthly_summary_documents(bq_client: Any, cfg: RagConfig) -> list[Document]:
    """Build one monthly summary document per YYYY-MM with borough breakdown and top 5 corridors."""
    borough_rows = _run_bq(
        bq_client,
        cfg,
        f"""
        SELECT
          trip_month,
          pickup_borough,
          SUM(trip_count) AS trips,
          ROUND(SUM(total_revenue), 2) AS revenue,
          ROUND(SUM(total_fare), 2) AS fare,
          ROUND(SUM(total_tip), 2) AS tip,
          SUM(total_distance_miles) AS sum_dist,
          SUM(total_duration_minutes) AS sum_dur,
          SUM(avg_tip_percentage * tip_pct_count) AS sum_tip_pct,
          SUM(tip_pct_count) AS cnt_tip_pct
        FROM `{cfg.summary_table_id}`
        GROUP BY 1, 2
        ORDER BY trip_month, trips DESC
        """,
    )
    corridor_rows = _run_bq(
        bq_client,
        cfg,
        f"""
        SELECT
          trip_month, pickup_borough, pickup_zone, dropoff_borough, dropoff_zone,
          SUM(trip_count) AS trips,
          ROUND(SUM(total_revenue), 2) AS revenue,
          ROUND(SUM(total_fare) / NULLIF(SUM(trip_count), 0), 2) AS avg_fare,
          ROUND(SUM(avg_tip_percentage * tip_pct_count) / NULLIF(SUM(tip_pct_count), 0), 2) AS avg_tip_pct
        FROM `{cfg.summary_table_id}`
        GROUP BY 1, 2, 3, 4, 5
        QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_month ORDER BY SUM(trip_count) DESC) <= 5
        ORDER BY trip_month, trips DESC
        """,
    )

    borough_by_month: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in borough_rows:
        borough_by_month[str(row["trip_month"])].append(row)

    corridors_by_month: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in corridor_rows:
        corridors_by_month[str(row["trip_month"])].append(row)

    docs: list[Document] = []
    for month, items in sorted(borough_by_month.items()):
        total_trips = sum(int(i["trips"]) for i in items)
        total_rev = sum(float(i["revenue"] or 0) for i in items)
        total_fare = sum(float(i["fare"] or 0) for i in items)
        total_tip = sum(float(i["tip"] or 0) for i in items)
        avg_dist = _weighted_avg(sum(float(i["sum_dist"] or 0) for i in items), total_trips)
        avg_dur = _weighted_avg(sum(float(i["sum_dur"] or 0) for i in items), total_trips)
        avg_fare = _weighted_avg(total_fare, total_trips)
        avg_tip = _weighted_avg(
            sum(float(i["sum_tip_pct"] or 0) for i in items),
            sum(int(i["cnt_tip_pct"] or 0) for i in items),
        )
        borough_lines = [
            f"- {i['pickup_borough']}: {int(i['trips']):,} trips, revenue ${float(i['revenue'] or 0):,.2f}, "
            f"avg tip {_weighted_avg(i['sum_tip_pct'], i['cnt_tip_pct']):.2f}%"
            for i in items
        ]
        corridor_lines = [
            f"- {c['pickup_borough']} ({c['pickup_zone']}) -> {c['dropoff_borough']} ({c['dropoff_zone']}): "
            f"{int(c['trips']):,} trips, avg fare ${float(c['avg_fare'] or 0):.2f}, avg tip {float(c['avg_tip_pct'] or 0):.2f}%"
            for c in corridors_by_month.get(month, [])
        ]
        content = "\n".join([
            f"NYC Yellow Taxi Gold Monthly Summary for {month}",
            f"Total trips in {month}: {total_trips:,}; revenue: ${total_rev:,.2f}; fares: ${total_fare:,.2f}; tips: ${total_tip:,.2f}.",
            (
                f"Averages in {month}: distance {avg_dist:.2f} miles, duration {avg_dur:.2f} minutes, "
                f"fare ${avg_fare:.2f}, tip {avg_tip:.2f}%."
            ),
            "Pickup boroughs:",
            *borough_lines,
            "Top 5 corridors:",
            *corridor_lines,
        ])
        docs.append(
            Document(
                page_content=content,
                metadata=_metadata(
                    doc_type="gold_monthly_borough",
                    source=cfg.summary_table_id,
                    month=month,
                ),
            )
        )
    return docs


def build_zone_dimension_documents(bq_client: Any, cfg: RagConfig) -> list[Document]:
    """Group all 265 NYC TLC taxi zones by borough for accurate entity disambiguation."""
    rows = _run_bq(
        bq_client,
        cfg,
        f"""
        SELECT location_id, borough, zone, service_zone
        FROM `{cfg.dim_zones_table_id}`
        ORDER BY borough, zone, location_id
        """,
    )
    by_borough: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_borough[str(row.get("borough") or "Unknown")].append(row)

    docs: list[Document] = []
    for borough, zones in sorted(by_borough.items()):
        zone_entries = [
            f"- {z['zone']} (location_id={z['location_id']}, service_zone={z['service_zone']})"
            for z in zones
        ]
        content = "\n".join([
            f"NYC Taxi Zones in Borough: {borough} ({len(zones)} zones)",
            "Exact zone names in Gold tables (pickup_zone / dropoff_zone):",
            *zone_entries,
        ])
        docs.append(
            Document(
                page_content=content,
                metadata=_metadata(doc_type="gold_zone_dim", source=cfg.dim_zones_table_id),
            )
        )
    return docs


def summarize_source_columns(source_columns: dict[str, Any]) -> str:
    """Collapse per-file column snapshots into distinct schema signatures and drift notes."""
    if not source_columns:
        return "No source_columns snapshot recorded."
    grouped: dict[tuple[str, ...], list[str]] = defaultdict(list)
    drift_cols: set[str] = set()
    for file_name, cols in sorted(source_columns.items()):
        if file_name == "_SUCCESS" or not isinstance(cols, list):
            continue
        sig = tuple(cols)
        grouped[sig].append(file_name)
        drift_cols.update(set(cols) - KNOWN_TRIP_COLUMNS)

    lines = [f"Distinct source schemas across {sum(len(v) for v in grouped.values())} files: {len(grouped)}"]
    for idx, (sig, files) in enumerate(sorted(grouped.items(), key=lambda item: -len(item[1])), start=1):
        sample = files[0] if len(files) == 1 else f"{files[0]} .. {files[-1]}"
        lines.append(f"- Schema {idx} ({len(files)} files, e.g. {sample}): {', '.join(sig)}")
    if drift_cols:
        lines.append(f"Columns outside canonical REQUIRED+KNOWN_OPTIONAL set: {', '.join(sorted(drift_cols))}")
    else:
        lines.append("All source columns fall within REQUIRED+KNOWN_OPTIONAL set.")
    return "\n".join(lines)


def build_run_report_documents(storage_client: Any, cfg: RagConfig) -> list[Document]:
    """Load run reports from gs://BUCKET/medallion/reports/<run_id>/report.json."""
    docs: list[Document] = []
    prefix = f"{cfg.reports_prefix}/"
    blobs = sorted(
        storage_client.list_blobs(cfg.bucket, prefix=prefix),
        key=lambda b: b.name,
    )
    for blob in blobs:
        if not blob.name.endswith("/report.json"):
            continue
        raw = json.loads(blob.download_as_text())
        run_id = str(raw.get("run_id") or blob.name.split("/")[-2])
        counts = raw.get("counts", {})
        qm = raw.get("quality_metrics", {})
        gate = qm.get("gate", {})
        rejections = raw.get("silver_rejections", {})
        dataproc = raw.get("dataproc", {})
        counts_by_month = raw.get("counts_by_month", {})
        month_keys = sorted(counts_by_month)
        coverage = (
            f"{len(month_keys)} months ({month_keys[0]} to {month_keys[-1]})"
            if month_keys
            else f"{qm.get('months', 0)} months"
        )
        schema_summary = summarize_source_columns(raw.get("source_columns", {}))

        lines = [
            f"Pipeline Run Report: {run_id}",
            f"Status: {raw.get('status')}; generated_at: {raw.get('generated_at')}; git_sha: {raw.get('git_sha')}",
            f"Coverage: {coverage}",
            (
                f"Counts: bronze_trips={counts.get('bronze_trips')}, bronze_trips_in_scope={counts.get('bronze_trips_in_scope')}, "
                f"silver_trips={counts.get('silver_trips')}, gold_trips={counts.get('gold_trips')}, gold_zones={counts.get('gold_zones')}"
            ),
            (
                f"Quality gate: passed={gate.get('passed')}, failed_checks={gate.get('failed_checks')}, "
                f"keep_ratio={raw.get('keep_ratio')}, rejection_rate={qm.get('rejection_rate')}"
            ),
            f"Silver rejections: {json.dumps(rejections, sort_keys=True)}",
            f"Dataproc metadata: {json.dumps(dataproc, sort_keys=True)}",
            schema_summary,
        ]
        # Clean sensitive patterns via agents.tools.scrub when present.
        content = _scrub_text("\n".join(lines))
        # Strip accidental double-newlines from any empty fields.
        content = re.sub(r"\n{3,}", "\n\n", content)
        docs.append(
            Document(
                page_content=content,
                metadata=_metadata(
                    doc_type="run_report",
                    source=f"gs://{cfg.bucket}/{blob.name}",
                    run_id=run_id,
                ),
            )
        )
    return docs


def build_schema_guide_documents(cfg: RagConfig) -> list[Document]:
    """Build BigQuery table guides, weighted-average formulas, and vetted GoogleSQL examples."""
    guides = [
        (
            f"BigQuery Table Guide: `{cfg.summary_table_id}` (PRIMARY table for monthly/yearly/borough/zone analytics)\n"
            "Use `gld_monthly_summary` whenever a question asks for monthly, yearly, borough, or pickup/dropoff zone totals, "
            "counts, revenues, top routes, or averages. It is ~100x faster and cheaper to scan than `gld_fact_trips`.\n"
            "Columns: trip_month (STRING 'YYYY-MM'), trip_year (INT64), pickup_borough (STRING), pickup_zone (STRING), "
            "dropoff_borough (STRING), dropoff_zone (STRING), trip_count (INT64), total_revenue (FLOAT64), total_fare (FLOAT64), "
            "total_tip (FLOAT64), total_distance_miles (FLOAT64), total_duration_minutes (FLOAT64), tip_pct_count (INT64), "
            "avg_distance_miles (FLOAT64), avg_duration_minutes (FLOAT64), avg_fare_amount (FLOAT64), avg_tip_percentage (FLOAT64).\n"
            "IMPORTANT weighted-average formulas when aggregating rows in `gld_monthly_summary`:\n"
            "- avg_fare_amount = SUM(total_fare) / NULLIF(SUM(trip_count), 0)\n"
            "- avg_distance_miles = SUM(total_distance_miles) / NULLIF(SUM(trip_count), 0)\n"
            "- avg_duration_minutes = SUM(total_duration_minutes) / NULLIF(SUM(trip_count), 0)\n"
            "- avg_tip_percentage = SUM(avg_tip_percentage * tip_pct_count) / NULLIF(SUM(tip_pct_count), 0)"
        ),
        (
            f"BigQuery Table Guide: `{cfg.fact_table_id}` & `{cfg.dim_zones_table_id}` (trip-level & dimension queries)\n"
            "Use `gld_fact_trips` ONLY when `gld_monthly_summary` cannot answer the question — such as exact `pickup_date`, "
            "hour-of-day (`EXTRACT(HOUR FROM pickup_at)`), `vendor_id`, `payment_type_id`, `passenger_count`, or individual trip percentiles.\n"
            "ALWAYS filter `gld_fact_trips` with `pickup_date BETWEEN DATE 'YYYY-MM-DD' AND DATE 'YYYY-MM-DD'` so BigQuery prunes Hive partitions "
            "and stays under the byte-scan limit.\n"
            "`gld_dim_taxi_zones` holds 265 zones with columns: location_id (INT64), borough (STRING), zone (STRING), service_zone (STRING).\n"
            "Note: Airport zone names in NYC TLC data are 'JFK Airport' (Queens), 'LaGuardia Airport' (Queens), and 'Newark Airport' (EWR)."
        ),
        (
            "BigQuery GoogleSQL Examples for NYC Taxi Gold Tables:\n"
            "Example 1 (Top pickup zones in 2024):\n"
            "SELECT pickup_borough, pickup_zone, SUM(trip_count) AS trips, ROUND(SUM(total_revenue), 2) AS revenue "
            "FROM gld_monthly_summary WHERE trip_year = 2024 GROUP BY 1, 2 ORDER BY trips DESC LIMIT 10\n"
            "Example 2 (Weighted average tip % from JFK Airport to Manhattan in 2024):\n"
            "SELECT SUM(trip_count) AS trips, ROUND(SUM(avg_tip_percentage * tip_pct_count) / NULLIF(SUM(tip_pct_count), 0), 2) AS avg_tip_pct "
            "FROM gld_monthly_summary WHERE trip_year = 2024 AND pickup_zone = 'JFK Airport' AND dropoff_borough = 'Manhattan'\n"
            "Example 3 (Daily trips by payment_type_id on a specific day using partition pruning):\n"
            "SELECT payment_type_id, COUNT(*) AS trips, ROUND(AVG(tip_percentage), 2) AS avg_tip_pct "
            "FROM gld_fact_trips WHERE pickup_date = DATE '2024-01-01' GROUP BY 1 ORDER BY trips DESC LIMIT 20"
        ),
    ]
    return [
        Document(
            page_content=text,
            metadata=_metadata(doc_type="schema_guide", source=cfg.full_dataset_id),
        )
        for text in guides
    ]


def build_all_documents(bq_client: Any, storage_client: Any, cfg: RagConfig) -> list[Document]:
    """Assemble the complete RAG knowledge corpus from Gold tables and run reports."""
    docs: list[Document] = []
    docs.extend(build_dataset_overview_documents(bq_client, cfg))
    docs.extend(build_yearly_summary_documents(bq_client, cfg))
    docs.extend(build_monthly_summary_documents(bq_client, cfg))
    docs.extend(build_zone_dimension_documents(bq_client, cfg))
    docs.extend(build_run_report_documents(storage_client, cfg))
    docs.extend(build_schema_guide_documents(cfg))
    return docs
