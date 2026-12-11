"""Downstream RAG indexing DAG triggered after promoted Gold tables update.

verify_gold_promoted -> refresh_gold_rag -> verify_rag_vector_search
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum

try:  # Airflow 3
    from airflow.sdk import DAG, Asset, task
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.datasets import Dataset as Asset
    from airflow.decorators import task

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "project-d744f265-a9df-4eb3-b93")
BUCKET = os.environ.get("NYC_TAXI_BUCKET") or os.environ.get("GCS_BUCKET", "nyc_taxi_51124112026")
LAKE_PREFIX = os.environ.get("GCS_LAKE_PREFIX", "medallion")
GOLD_DATASET = Asset(f"gs://{BUCKET}/{LAKE_PREFIX}/gold/gld_fact_trips")

with DAG(
    dag_id="nyc_taxi_gold_rag",
    description="Sync BigQuery Gold tables and refresh BigQuery Vector Search after Gold promotion",
    schedule=[GOLD_DATASET],
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    params={"skip_bq_sync": False},
    tags=["nyc-taxi", "rag", "bigquery", "langchain"],
) as dag:

    @task(task_id="verify_gold_promoted")
    def verify_gold_promoted() -> dict[str, str]:
        """Ensure promoted Gold _SUCCESS markers exist before updating BigQuery tables."""
        from google.cloud import storage

        from rag.bq_tables import verify_promoted_gold_ready
        from rag.config import RagConfig

        cfg = RagConfig.from_env()
        verify_promoted_gold_ready(storage.Client(project=cfg.project_id), cfg)
        return {
            "project_id": cfg.project_id,
            "gold_trips_uri": cfg.gold_trips_uri,
            "gold_zones_uri": cfg.gold_zones_uri,
        }

    @task(
        task_id="refresh_gold_rag",
        retries=3,
        retry_delay=timedelta(minutes=2),
    )
    def refresh_gold_rag(**context) -> dict:
        """Sync BigQuery Gold external/summary tables and rebuild BigQuery Vector Search."""
        from rag.config import RagConfig
        from rag.ingest import ingest_pipeline

        cfg = RagConfig.from_env()
        skip_bq_sync = bool((context.get("params") or {}).get("skip_bq_sync", False))
        summary = ingest_pipeline(cfg, skip_bq_sync=skip_bq_sync)
        print(f"RAG ingest summary: {summary}")
        return summary

    @task(task_id="verify_rag_vector_search")
    def verify_rag_vector_search(summary: dict) -> dict:
        """Verify indexed row counts and embedding retrieval without depending on a chat LLM."""
        from google.cloud import bigquery

        from rag.config import RagConfig
        from rag.ingest import create_vector_store

        if int(summary.get("documents_indexed") or 0) <= 0:
            raise ValueError(f"RAG ingestion indexed zero documents: {summary}")

        cfg = RagConfig.from_env()
        bq = bigquery.Client(project=cfg.project_id, location=cfg.bq_location)
        table = bq.get_table(cfg.vector_table_id)
        if int(table.num_rows or 0) <= 0:
            raise ValueError(f"Vector table {cfg.vector_table_id} is empty after ingestion")

        store = create_vector_store(cfg)
        hits = store.similarity_search_with_score("NYC taxi quality gate and monthly summary", k=2)
        if not hits:
            raise ValueError("BigQueryVectorStore returned 0 hits for smoke search")
        return {
            "vector_table": cfg.vector_table_id,
            "table_rows": int(table.num_rows or 0),
            "smoke_hits": len(hits),
        }

    ready = verify_gold_promoted()
    ingest_summary = refresh_gold_rag()
    verified = verify_rag_vector_search(ingest_summary)
    ready >> ingest_summary >> verified
