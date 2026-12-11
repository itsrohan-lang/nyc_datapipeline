"""BigQuery Gold external/summary table management and guarded read-only SQL execution."""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from rag.config import RagConfig

_FORBIDDEN_SQL_TOKENS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|TRUNCATE|MERGE|GRANT|REVOKE|EXECUTE|CALL|EXPORT|LOAD)\b",
    re.IGNORECASE,
)
_CODE_FENCE_RE = re.compile(r"^```(?:sql)?\s*\n?(.*?)\n?```\s*$", re.IGNORECASE | re.DOTALL)
_STRING_OR_COMMENT_RE = re.compile(r"'(?:\\.|[^'])*'|\"(?:\\.|[^\"])*\"|--[^\n]*|/\*.*?\*/", re.DOTALL)


@dataclass(frozen=True)
class SqlExecutionResult:
    """Structured output and scan metadata from a guarded BigQuery read-only query."""

    sql: str
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    bytes_processed: int
    truncated: bool


def verify_promoted_gold_ready(storage_client: Any, cfg: RagConfig) -> None:
    """Verify both promoted Gold tables have _SUCCESS markers; never read *_stage."""
    bucket = storage_client.bucket(cfg.bucket)
    missing = [
        prefix
        for prefix in (cfg.gold_zones_prefix, cfg.gold_trips_prefix)
        if not bucket.blob(f"{prefix}/_SUCCESS").exists()
    ]
    if missing:
        raise FileNotFoundError(
            f"Promoted Gold _SUCCESS markers missing under gs://{cfg.bucket}: {missing}. "
            "Run and promote the medallion pipeline before ingesting RAG."
        )


def ensure_dataset(bq_client: Any, cfg: RagConfig) -> Any:
    """Create the BigQuery dataset in cfg.bq_location if it does not yet exist."""
    from google.cloud import bigquery

    dataset = bigquery.Dataset(cfg.full_dataset_id)
    dataset.location = cfg.bq_location
    dataset.description = "NYC Taxi Gold analytics tables and BigQuery Vector Search corpus."
    return bq_client.create_dataset(dataset, exists_ok=True)


def sync_gold_external_tables(bq_client: Any, cfg: RagConfig) -> None:
    """Create or replace external BigQuery tables over promoted Gold GCS Parquet files."""
    from google.cloud import bigquery

    ensure_dataset(bq_client, cfg)

    zones_ext = bigquery.ExternalConfig("PARQUET")
    zones_ext.source_uris = [cfg.gold_zones_uri]
    zones_table = bigquery.Table(cfg.dim_zones_table_id)
    zones_table.external_data_configuration = zones_ext
    zones_table.description = "Promoted Gold taxi zone dimension (265 NYC TLC zones)."
    bq_client.delete_table(cfg.dim_zones_table_id, not_found_ok=True)
    bq_client.create_table(zones_table)

    trips_ext = bigquery.ExternalConfig("PARQUET")
    trips_ext.source_uris = [cfg.gold_trips_uri]
    hive_opts = bigquery.HivePartitioningOptions()
    hive_opts.mode = "AUTO"
    hive_opts.source_uri_prefix = cfg.gold_trips_uri_prefix
    trips_ext.hive_partitioning = hive_opts
    trips_table = bigquery.Table(cfg.fact_table_id)
    trips_table.external_data_configuration = trips_ext
    trips_table.description = (
        "Promoted Gold taxi trips fact table partitioned by pickup_date (YYYY-MM-DD)."
    )
    bq_client.delete_table(cfg.fact_table_id, not_found_ok=True)
    bq_client.create_table(trips_table)


def refresh_monthly_summary_table(bq_client: Any, cfg: RagConfig) -> int:
    """Materialize a compact monthly/zone rollup table from Gold for fast RAG & SQL."""
    query = f"""
    CREATE OR REPLACE TABLE `{cfg.summary_table_id}`
    CLUSTER BY trip_month, pickup_borough, dropoff_borough AS
    SELECT
      FORMAT_DATE('%Y-%m', pickup_date) AS trip_month,
      EXTRACT(YEAR FROM pickup_date) AS trip_year,
      COALESCE(pickup_borough, 'Unknown') AS pickup_borough,
      COALESCE(pickup_zone, 'Unknown') AS pickup_zone,
      COALESCE(dropoff_borough, 'Unknown') AS dropoff_borough,
      COALESCE(dropoff_zone, 'Unknown') AS dropoff_zone,
      COUNT(*) AS trip_count,
      ROUND(SUM(total_amount), 2) AS total_revenue,
      ROUND(SUM(fare_amount), 2) AS total_fare,
      ROUND(SUM(tip_amount), 2) AS total_tip,
      ROUND(SUM(trip_distance_miles), 3) AS total_distance_miles,
      ROUND(SUM(trip_duration_minutes), 2) AS total_duration_minutes,
      COUNT(tip_percentage) AS tip_pct_count,
      ROUND(AVG(trip_distance_miles), 3) AS avg_distance_miles,
      ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_minutes,
      ROUND(AVG(fare_amount), 2) AS avg_fare_amount,
      ROUND(AVG(tip_percentage), 2) AS avg_tip_percentage
    FROM `{cfg.fact_table_id}`
    WHERE pickup_date IS NOT NULL
    GROUP BY 1, 2, 3, 4, 5, 6
    """
    job = bq_client.query(query, location=cfg.bq_location)
    job.result()
    table = bq_client.get_table(cfg.summary_table_id)
    table.description = (
        "Monthly pickup/dropoff zone summary materialized from promoted Gold trips."
    )
    bq_client.update_table(table, ["description"])
    return int(table.num_rows or 0)


def strip_sql_fences(sql: str) -> str:
    """Remove optional markdown SQL fences and trailing semicolons from LLM output."""
    cleaned = sql.strip()
    match = _CODE_FENCE_RE.match(cleaned)
    if match:
        cleaned = match.group(1).strip()
    return cleaned.rstrip(";").strip()


def validate_readonly_sql(sql: str, allowed_dataset: str | None = None) -> str:
    """Ensure SQL is a single read-only SELECT/WITH statement without DDL/DML."""
    cleaned = strip_sql_fences(sql)
    if not cleaned:
        raise ValueError("Generated SQL query is empty.")

    unquoted = _STRING_OR_COMMENT_RE.sub(" ", cleaned)
    if ";" in unquoted:
        raise ValueError("Multiple SQL statements are not allowed.")
    if not re.match(r"^\s*(SELECT|WITH)\b", unquoted, re.IGNORECASE):
        raise ValueError("Only read-only SELECT or WITH queries are permitted.")
    forbidden = _FORBIDDEN_SQL_TOKENS.search(unquoted)
    if forbidden:
        raise ValueError(f"Disallowed SQL keyword detected: {forbidden.group(1).upper()}")
    if allowed_dataset:
        # Block explicit references to tables outside the configured RAG dataset.
        backticked = re.findall(r"`([^`]+)`", cleaned)
        for ident in backticked:
            parts = ident.split(".")
            if len(parts) >= 2 and parts[-2] != allowed_dataset:
                raise ValueError(
                    f"Query references table outside dataset '{allowed_dataset}': {ident}"
                )
    return cleaned


def execute_readonly_sql(
    bq_client: Any,
    cfg: RagConfig,
    sql: str,
    *,
    max_rows: int = 50,
) -> SqlExecutionResult:
    """Dry-run check byte scan cost, then execute read-only BigQuery SQL."""
    from google.cloud import bigquery

    cleaned = validate_readonly_sql(sql, allowed_dataset=cfg.bq_dataset)

    dry_config = bigquery.QueryJobConfig(
        dry_run=True,
        use_query_cache=False,
        default_dataset=cfg.full_dataset_id,
    )
    dry_job = bq_client.query(cleaned, job_config=dry_config, location=cfg.bq_location)
    estimated_bytes = int(dry_job.total_bytes_processed or 0)
    if estimated_bytes > cfg.max_bytes_billed:
        limit_gb = cfg.max_bytes_billed / (1024**3)
        est_gb = estimated_bytes / (1024**3)
        raise ValueError(
            f"Query estimated to scan {est_gb:.2f} GiB, exceeding cap of {limit_gb:.2f} GiB. "
            "Use gld_monthly_summary or filter gld_fact_trips by pickup_date."
        )

    exec_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=cfg.max_bytes_billed,
        default_dataset=cfg.full_dataset_id,
        use_query_cache=True,
    )
    job = bq_client.query(cleaned, job_config=exec_config, location=cfg.bq_location)
    iterator = job.result(max_results=max_rows + 1)
    columns = [field.name for field in iterator.schema]
    all_rows = [{col: _json_safe(row[col]) for col in columns} for row in iterator]
    truncated = len(all_rows) > max_rows
    rows = all_rows[:max_rows]
    bytes_processed = int(job.total_bytes_processed or estimated_bytes)
    return SqlExecutionResult(
        sql=cleaned,
        columns=columns,
        rows=rows,
        row_count=len(rows),
        bytes_processed=bytes_processed,
        truncated=truncated,
    )


def _json_safe(value: Any) -> Any:
    """Coerce BigQuery DATE/TIMESTAMP/Decimal values into JSON-serializable primitives."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def get_table_schemas(bq_client: Any, cfg: RagConfig) -> str:
    """Render concise BigQuery table schemas for Text-to-SQL grounding."""
    lines: list[str] = []
    for table_id in (cfg.summary_table_id, cfg.dim_zones_table_id, cfg.fact_table_id):
        try:
            table = bq_client.get_table(table_id)
        except Exception as exc:  # noqa: BLE001
            lines.append(f"Table `{table_id}`: unavailable ({exc})")
            continue
        cols = ", ".join(f"{field.name} {field.field_type}" for field in table.schema)
        desc = f" -- {table.description}" if table.description else ""
        lines.append(f"Table `{table_id}`{desc}\n  Columns: {cols}")
    return "\n\n".join(lines)
