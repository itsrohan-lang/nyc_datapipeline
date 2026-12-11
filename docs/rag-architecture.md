# Gold Agentic RAG Architecture (`rag/`)

The RAG pipeline sits downstream of `promote_gold` and reads **only** promoted Gold tables in GCS (verified via `_SUCCESS` markers) plus per-run quality reports (`medallion/reports/<run_id>/report.json`).

## Architecture Overview

```text
gs://nyc_taxi_51124112026/medallion/
  ├── gold/gld_dim_taxi_zones/*.parquet   ──▶ BigQuery external table (`gld_dim_taxi_zones`)
  ├── gold/gld_fact_trips/*.parquet       ──▶ BigQuery Hive-partitioned external table (`gld_fact_trips`)
  │                                            └─▶ Materialized rollup (`gld_monthly_summary`, ~2.77M rows)
  └── reports/<run_id>/report.json        ──▶ Summarized + scrubbed via `agents.tools.scrub`
                                               │
                                               ▼
                                 `rag_knowledge_base` (BigQueryVectorStore, COSINE, `text-embedding-005`)
                                               │
                                               ▼
User Query ─▶ `AgenticGoldRag` (LangGraph ReAct loop, max_steps=6)
                ├── `search_gold_knowledge`   (BigQuery Vector Search)
                ├── `list_taxi_zones`         (265-zone entity resolution)
                ├── `get_gold_table_schemas`  (live BigQuery schemas)
                └── `run_gold_sql`            (guarded read-only SQL, 5 GiB cap, auto self-repair)
                │
                ▼
         Grounded `RagAnswer` (with `tool_trace`, `sql_queries`, and `sources`)
```

> Both `--mode agentic` (`AgenticGoldRag` in `rag/agent.py`, default) and `--mode structured` (`HybridGoldRag` in `rag/chain.py`) are supported.

## BigQuery Dataset & Tables (`nyc_taxi_rag`, `asia-south1`)

| Table | Kind | Grain / Volume | Purpose |
|---|---|---|---|
| `gld_dim_taxi_zones` | External (Parquet) | 265 zones | Zone/borough reference lookup |
| `gld_fact_trips` | Hive External (Parquet) | 331.1M trips, partitioned by `pickup_date` | Trip-level / day / hour / vendor / payment queries |
| `gld_monthly_summary` | Native (Clustered) | ~2.77M `(trip_month, pu_zone, do_zone)` rows | Fast, low-cost monthly/yearly/borough/corridor SQL |
| `rag_knowledge_base` | Native (`BigQueryVectorStore`) | 116 documents (`768`-d embeddings) | Semantic retrieval over summaries, zones, reports, SQL guides |

### Weighted Averages in `gld_monthly_summary`

Because `gld_monthly_summary` aggregates over `(trip_month, pickup_borough, pickup_zone, dropoff_borough, dropoff_zone)`, SQL queries rolling up multiple rows use weighted totals stored in the table:
- `avg_fare_amount = SUM(total_fare) / NULLIF(SUM(trip_count), 0)`
- `avg_distance_miles = SUM(total_distance_miles) / NULLIF(SUM(trip_count), 0)`
- `avg_duration_minutes = SUM(total_duration_minutes) / NULLIF(SUM(trip_count), 0)`
- `avg_tip_percentage = SUM(avg_tip_percentage * tip_pct_count) / NULLIF(SUM(tip_pct_count), 0)`

## Vector Corpus (`rag/documents.py`)

Rather than embedding 331M raw trip rows, `build_all_documents()` builds 4 dense document categories:
1. **`gold_monthly_borough`**: 1 dataset overview + annual summaries (`2019`–`2026`) + monthly citywide/borough/top-5 corridor summaries.
2. **`gold_zone_dim`**: All 265 NYC TLC zones grouped by borough (`location_id`, `zone`, `service_zone`) for entity disambiguation.
3. **`run_report`**: Summarized `report.json` metrics (`counts`, `keep_ratio`, `quality_metrics`, `silver_rejections`, distinct `source_columns` signatures), scrubbed via `agents.tools.scrub`.
4. **`schema_guide`**: BigQuery table guides and vetted GoogleSQL examples.

## SQL Safety Guardrails (`rag/bq_tables.py`)

Every generated SQL query passes through `validate_readonly_sql()` and `execute_readonly_sql()`:
- Strips markdown fences and trailing semicolons; rejects multi-statement queries (`;`).
- Allows only `SELECT` / `WITH`; blocks DDL/DML keywords (`INSERT`, `UPDATE`, `DELETE`, `DROP`, `CREATE`, `ALTER`, `TRUNCATE`, `MERGE`, `EXPORT`, `LOAD`, etc.).
- Rejects explicit cross-dataset table references outside `cfg.bq_dataset`.
- Runs a BigQuery `dry_run` estimate first and aborts queries exceeding `max_bytes_billed` (`5 GiB` default).
- Caps returned rows (`max_rows=50`) before serializing to the synthesizer prompt.

## Configuration & LLM Providers (`rag/config.py`)

`RagConfig.from_env()` loads defaults compatible with `.env` (sourced automatically by `scripts/run_rag.sh`):

| Env Var | Default | Notes |
|---|---|---|
| `GCP_PROJECT_ID` | `project-d744f265-a9df-4eb3-b93` | BigQuery, GCS, and Vertex embeddings project |
| `NYC_TAXI_BUCKET` / `GCS_BUCKET` | `nyc_taxi_51124112026` | Promoted Gold & reports bucket |
| `BQ_RAG_DATASET` / `BQ_LOCATION` | `nyc_taxi_rag` / `asia-south1` | Co-located with GCS bucket |
| `RAG_EMBEDDING_MODEL` / `RAG_EMBEDDING_LOCATION` | `text-embedding-005` / `us-central1` | 768-dim embeddings |
| `OPENROUTER_API_KEY` | `None` | When set, selects `openrouter` (`openai/gpt-4o-mini`) |
| `GEMINI_API_KEY` / `GOOGLE_API_KEY` | `None` | When set (and no OpenRouter key), selects AI Studio (`gemini-2.5-flash`) |
| `RAG_LLM_PROVIDER` | auto (`openrouter` \| `gemini` \| `vertex`) | Overrides auto-detection |
| `RAG_LLM_MODEL` | provider default | Overrides chat model (`gemini-3.8-flash` on Vertex) |
| `RAG_MAX_BYTES_BILLED` | `5368709120` (`5 GiB`) | BigQuery scan guardrail |

## What Remains / Backlog

1. **Cloud Composer Runtime Packaging**: Re-run `scripts/create_composer_env.sh` when ready to host Airflow in the cloud; note `composer-requirements.txt` currently omits `requirements-rag.txt` (`langchain-*`, `langchain-openai`, `pandas-gbq`), so add needed RAG packages if `nyc_taxi_gold_rag` will run inside Composer workers.
2. **Vertex AI Trial Billing (`403 PERMISSION_DENIED`)**: Upgrading `billingAccounts/011FF2-04BC84-316A8B` out of GCP Free Trial removes the intermittent Vertex Gemini `403` error for both `nyc_taxi_dataproc` HITL agents and Vertex mode in `rag/`.
3. **Atomic Gold Promotion**: `copy_staged_gold` in `dags/nyc_taxi_dataproc_dag.py` deletes live Gold objects before copying `_stage`, and `promote_gold` has `retries=0`. Adding retries or copy-then-prune makes live swaps resilient to transient GCS errors.
4. **RAG Eval Suite & Optional UI**: Add a fixture-based evaluation harness (similar to `evals/triage_harness.py`) for routing, SQL accuracy, and groundedness, plus an optional FastAPI/Streamlit frontend over `HybridGoldRag`.
5. **Pytest Config Consolidation**: Unify `pytest.ini` and `[tool.pytest.ini_options]` in `pyproject.toml` so `pytest` does not warn about dual config files.
