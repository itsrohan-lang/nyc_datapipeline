# NYC Taxi medallion pipeline on GCP

[![ci-cd](https://github.com/itsrohan-lang/nyc_datapipeline/actions/workflows/ci-cd.yml/badge.svg?branch=main)](https://github.com/itsrohan-lang/nyc_datapipeline/actions/workflows/ci-cd.yml)

Batch medallion pipeline over 94 months of NYC yellow-taxi data. Cloud Composer (Airflow 3) orchestrates an
ephemeral Dataproc Spark cluster; GitHub Actions runs lint, tests and DAG checks, then deploys code to GCS on
`main`. The data path is deterministic: `download -> cluster -> Spark medallion -> validate -> HITL review ->
promote -> cleanup`.

> The validated run archived **333.9M Bronze rows**, **331.1M Silver/Gold trips** and **265 taxi zones**. The
> Composer environment and Dataproc compute used for that run were deleted after validation; the GCS lake
> `gs://nyc_taxi_51124112026` is retained. The checked-in images below are the presentation evidence, so the
> README does not depend on a live UI.

## Architecture

![Architecture on GCP](docs/images/architecture-gcp.png)

- **Airflow (Cloud Composer)** schedules the run, submits Dataproc jobs, pauses on human-review actions and
  always runs cleanup.
- **Dataproc (Spark)** builds Bronze lineage, typed/validated/de-duplicated Silver, and Gold dimension + fact.
  Gold is written to `*_stage` first.
- **GCS** holds raw files, the medallion layers and per-run report artifacts.
- **BigQuery & LangChain Agentic RAG (`rag/`)** sits downstream of promoted Gold: external tables (`gld_fact_trips`,
  `gld_dim_taxi_zones`) plus a materialized `gld_monthly_summary` table in `asia-south1`, a `BigQueryVectorStore`
  (`rag_knowledge_base`) indexed with Vertex `text-embedding-005`, and a bounded LangGraph ReAct agent with
  BigQuery vector search, zone lookup, schema inspection, and read-only SQL tools.
  See [`docs/rag-architecture.md`](docs/rag-architecture.md).
- **Agents are read-only advisors.** Schema-drift and quality reviews use Airflow 3 HITL review. Failure
  triage runs only when a task fails. Tool output is treated as untrusted, secret-scrubbed data; the agents
  never write data or decide pass/fail.
- **Code owns the gate.** `promote_gold` checks `quality_metrics.gate.passed` and only then copies staged Gold
  to the live path. A human must also approve the HITL reviews.

## Validated run at a glance

| Evidence | Result |
|---|---|
| Run | `composer_hitl_20261130a` |
| Counts | Bronze `333,893,272` (`333,891,615` in scope), Silver/Gold `331,089,322`, Gold zones `265` |
| Coverage | `94` months, `2019-01` through `2026-09` |
| Quality gate | **PASSED** — keep ratio `0.991607` (min `0.90`), rejection rate `0.000275` (max `0.10`) |
| Silver rejections | `negative_duration=78,772`, `invalid_distance=11,440`, `pickup_out_of_range=1,657`, `missing_timestamps=0` |
| Dataproc | `composer-hitl-20261130a-medallion-1`, `composer-hitl-20261130a-validate-1` |
| Run Git SHA | `b98d3b6775c1f202558a7a94695c4b453c7e0df7` |

## Sample Bronze / Silver / Gold output

Compact preview; full tables are in [`docs/samples/medallion-outputs.md`](docs/samples/medallion-outputs.md).

| Layer | Example row |
|---|---|
| Bronze | `VendorID=1`, pickup `2019-02-01 00:59:04`, locations `48 -> 234`, distance `2.1`, total `12.30` |
| Silver | `trip_id=001d3c73…`, pickup `2024-01-01 07:49:35`, locations `42 -> 1`, distance `26.41`, total `175.70` |
| Gold dimension | `location_id=1`, `EWR / Newark Airport / EWR` |
| Gold fact | `000dfb27…`, `Manhattan: Upper West Side North -> Clinton East`, tip `0.0%` |

Bronze keeps the source columns and adds `source_file` / `ingested_at` lineage. Silver standardizes names,
computes a deterministic `trip_id`, validates timestamps/distance/duration and de-duplicates. Gold joins the
zone dimension, computes `trip_duration_minutes` and `tip_percentage`, and writes one fact file per
`pickup_date` after the layout fix.

## Data quality report example

![Data quality report](docs/images/data-quality-report.png)

Every validated run writes `gs://BUCKET/medallion/reports/<run_id>/report.json` plus
`silver_rejections.json` and `source_columns.json`. Excerpt from the validated run:

```json
{
  "run_id": "composer_hitl_20261130a",
  "status": "validated",
  "git_sha": "b98d3b6775c1f202558a7a94695c4b453c7e0df7",
  "counts": {
    "bronze_trips": 333893272,
    "bronze_trips_in_scope": 333891615,
    "silver_trips": 331089322,
    "gold_trips": 331089322,
    "gold_zones": 265
  },
  "keep_ratio": 0.991607,
  "quality_metrics": {
    "gate": { "passed": true, "failed_checks": [] },
    "rejection_rate": 0.000275,
    "months": 94
  },
  "silver_rejections": {
    "negative_duration": 78772,
    "invalid_distance": 11440,
    "pickup_out_of_range": 1657,
    "missing_timestamps": 0
  },
  "dataproc": {
    "jobs": {
      "medallion": "composer-hitl-20261130a-medallion-1",
      "validate": "composer-hitl-20261130a-validate-1"
    }
  }
}
```

The report also contains `counts_by_month` and `source_columns` for every raw file, so a reviewer can audit
coverage, rejected rows and schema changes without reading raw trip data. The deterministic limits live in
`src/report.py`; the report is produced before any promotion.

## Airflow DAG screenshot

![Airflow DAG UI](docs/images/airflow-dag.png)

Actual Airflow UI screenshot from the validated Composer run `composer_hitl_20261130a` (manual run starting
`2026-11-30 11:21:48`, duration `12:07:48`). The DAG runs on `0 6 15 * *` with `catchup=False` and
`max_active_runs=1`:

1. `download_new_months` skips months that are already present in the lake.
2. `create_cluster` creates the single-node Spark cluster.
3. `run_medallion` writes Bronze/Silver and staged Gold.
4. `validate_output` writes the report and evaluates the deterministic gate.
5. `check_schema_drift` and `review_data_quality` run in parallel and wait for HITL approval.
6. `promote_gold` copies staged Gold only after the gate passes and both reviews are approved.
7. `delete_cluster` always runs (`all_done`); `triage_failure` runs only on failure (`one_failed`).

## Performance and reliability measurements

![Performance measurements](docs/images/performance.png)

| Change | Before | After | Evidence |
|---|---|---|---|
| Validation timeout + scans | 30-minute Airflow timeout; validation retried/failed | `2h` timeout and optimized counts (one Bronze scan, Gold scan reused) | `validate_output` succeeded on try 4; `report.json` written |
| Dataproc memory | Driver OOM / earlyoom kills | `8g` driver, `18g` executor, 2 executors, dynamic allocation off | Medallion job completed without OOM |
| Gold promotion layout | ~74.6k tiny fact files; ~88 min copy | One file per `pickup_date` (~2.8k files), projected ~3–4 min | Local dry run: `120 -> 30` files for 30 days with identical row count |
| Test suite | — | `39 passed` | `ruff check .` + local Spark pytest |

The next promotion after the layout change (commit `0c2bd14`) still has to delete the old ~74.6k-file live
layout once; later promotions get the full steady-state benefit. The figures above separate observed run
evidence from the projected steady-state promotion time.

## Repository layout

```text
src/
  common.py        paths, Spark session, CLI args
  bronze.py        raw trips (fact) + taxi zones (dim)      --only all|fact|dim
  silver.py        typed / validated / de-duplicated        --only all|fact|dim
  gold.py          business-ready zones + enriched trips    --only all|fact|dim
  pipeline_all.py  bronze -> silver -> gold in ONE Spark session  (used on the cluster)
  validate.py      row-count checks (fails the job on problems)
  report.py        partial report artifacts + deterministic quality gate
agents/tools.py                 read-only, secret-scrubbing tools for the agents
evals/                          offline and saved-log Gemini triage evals
rag/                            LangGraph Agentic + Hybrid RAG over promoted Gold (BigQuery Vector Search + guarded SQL)
dags/nyc_taxi_dataproc_dag.py   download -> cluster -> staged pipeline -> validate -> review -> promote -> cleanup
dags/nyc_taxi_rag_dag.py        Asset-triggered RAG refresh after promote_gold
scripts/                        setup_gcp.sh, run_local.sh, dataproc_once.sh, create_composer_env.sh, create_airflow_vm.sh, run_rag.sh
.github/workflows/ci-cd.yml     lint + tests + DAG check + RAG tests on PR/push; deploy code to GCS on main
docs/images/                    architecture, DAG, quality-report and performance evidence
docs/samples/                   sampled Bronze/Silver/Gold output
docs/rag-architecture.md        BigQuery Gold schema, vector corpus, SQL guardrails, and remaining roadmap
```

## 1. Test locally (layer by layer)

```bash
python -m venv .venv && source .venv/bin/activate && pip install -r requirements-dev.txt
pytest -q --ignore=tests/test_dag.py        # unit tests + a tiny end-to-end run

scripts/run_local.sh bronze                 # or: silver | gold | all | validate
scripts/run_local.sh                        # bronze silver gold validate, using ~/tlc/... as before
```

## 2. One-time GCP setup

```bash
gcloud auth application-default login       # lets local Airflow talk to GCP
scripts/setup_gcp.sh YOUR_GITHUB_USER/YOUR_REPO
source .env                                 # sets GCP_PROJECT_ID, GCS_BUCKET, DATAPROC_REGION
```

The script enables the APIs, picks the Dataproc region from your bucket's location, grants the cluster's
service account access, and creates the keyless GitHub -> GCP link (Workload Identity Federation). It prints
the two GitHub secrets to add.

## 3. First cloud run without Airflow (recommended before the DAG)

```bash
source .env && scripts/dataproc_once.sh
```

Uploads `src/`, creates a single-node cluster, runs pipeline + validate, and **always deletes the cluster**
(also on failure).

## 4. Airflow DAG

```bash
pip install "apache-airflow==3.4.0" apache-airflow-providers-google apache-airflow-providers-standard \
  "apache-airflow-providers-common-ai[google]" "pydantic-ai-slim[google]"
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags
source .env && airflow standalone
```

Trigger `nyc_taxi_dataproc`. Params: `month` (`YYYY-MM`) and `force_rebuild` (rebuild even if nothing new).
Cluster per run: single node, `n2-highmem-8` by default (8 vCPU/64 GB, override `DATAPROC_MACHINE_TYPE`),
deleted at the end, plus a 6 h auto-delete TTL as a safety net. Dataproc runs in `asia-south1` to match the
bucket (E2 quota is zero there, so use N2). Silver writes 90 pickup days per batch by default
(`SILVER_BATCH_DAYS`) to cut repeated Bronze scans.

On a failed run, `triage_failure` reads Dataproc job status/driver logs and the run report through
read-only, secret-scrubbing tools; it returns a structured, advisory `Diagnosis`. On a successful run, Gold is
written to `gld_dim_taxi_zones_stage` / `gld_fact_trips_stage`, then the two review agents advise in parallel.
Both use Airflow 3 HITL review, so a human approves or rejects the advice in the UI. Offline evals:
`python -m evals.triage_harness`. Live Gemini evals through Vertex/ADC (no cluster, saved logs only, token
counts included): `python -m evals.live_triage --output evals/last_live.json`.

## 4b. Run Airflow on managed Cloud Composer

```bash
source .env && scripts/create_composer_env.sh
```

This creates/updates the Cloud Composer 3 environment `nyc-taxi-airflow` in `asia-south1` (small size,
Airflow 3.3.1) using the `airflow-runner` service account. Composer supplies `google_cloud_default` through
ADC, so no Airflow connection setup or VM is needed. The account already has Dataproc and bucket access; the
script also grants `roles/composer.worker` for Composer and CI.

The script installs `apache-airflow-providers-common-ai[google]` and `pydantic-ai-slim[google]` from
`composer-requirements.txt`, exports `AIRFLOW_CONN_PYDANTICAI_VERTEX_DEFAULT` with
`google-cloud:gemini-3.8-flash`, and copies `dags/*.py`, `agents/*.py`, and `rag/*.py` into Composer's DAG
bucket. HITL reviews appear in the Composer UI under **Required Actions**. Open the UI with:

```bash
gcloud composer environments describe nyc-taxi-airflow --location asia-south1 --format='value(config.airflowUri)'
```

`scripts/create_airflow_vm.sh` and `vm/startup.sh` are kept only as a self-managed fallback; the old
`airflow-vm` is not required once Composer is validated. The Composer environment from the archived run has
since been deleted as part of compute cleanup, so re-run the script to recreate it.

## 5. CI/CD

[![ci-cd](https://github.com/itsrohan-lang/nyc_datapipeline/actions/workflows/ci-cd.yml/badge.svg?branch=main)](https://github.com/itsrohan-lang/nyc_datapipeline/actions/workflows/ci-cd.yml)

- Pull request / push: `ruff check .`, Spark + unit tests (`requirements-dev.txt`), Airflow DAG import + wiring tests (`tests/test_dag.py`), and RAG unit + SQL-guardrail tests (`tests/test_rag.py` with `requirements-rag.txt`).
- Push to `main`: copies `src/*.py` to `gs://BUCKET/code/<commit>/` and `gs://BUCKET/code/latest/` (the DAG
  runs `code/latest`), writes `git_sha.txt` beside them, and copies `dags/*.py`, `agents/*.py`, and `rag/*.py` to the shared
  `gs://BUCKET/dags/`, `gs://BUCKET/agents/`, and `gs://BUCKET/rag/`. It also copies them into the managed Composer DAG bucket when
  that environment exists; after compute cleanup the step skips cleanly when `COMPOSER_ENV` is absent.

## 6. Agentic RAG over Promoted Gold (`rag/`)

A LangChain + LangGraph + Google Cloud Agentic RAG pipeline sits downstream of `promote_gold` (reading only
promoted Gold tables with `_SUCCESS` markers and run reports in GCS):

- **BigQuery Gold & Rollup Layer (`rag/bq_tables.py`)**: Exposes `gld_dim_taxi_zones` and Hive-partitioned
  `gld_fact_trips` as BigQuery external tables in `asia-south1`, and materializes `gld_monthly_summary`
  (~2.77M monthly origin-destination zone summaries) for low-cost analytics.
- **BigQuery Vector Search (`rag/ingest.py`, `rag/documents.py`)**: Embeds compact Gold monthly/annual/borough
  summaries, the 265-zone lookup reference, scrubbed run reports (`report.json`), and BigQuery SQL schema guides
  via `GoogleGenerativeAIEmbeddings` (`text-embedding-005`) into `BigQueryVectorStore` (`rag_knowledge_base`).
- **LangGraph ReAct Agent (`rag/agent.py`, `rag/chain.py`)**: `AgenticGoldRag` runs a bounded multi-step tool loop
  (`search_gold_knowledge`, `list_taxi_zones`, `get_gold_table_schemas`, `run_gold_sql`) with automatic SQL
  self-correction, a `5 GiB` BigQuery `dry_run` scan cap, and step-budget protection (`--mode structured` remains
  available for single-pass routing). Configured via OpenRouter (`OPENROUTER_API_KEY`), Google AI Studio
  (`GEMINI_API_KEY`), or Vertex AI (`gemini-3.8-flash`).
- **Airflow Hook (`dags/nyc_taxi_rag_dag.py`)**: `nyc_taxi_dataproc.promote_gold` emits the `GOLD_DATASET` asset,
  triggering `nyc_taxi_gold_rag` (`verify_gold_promoted -> refresh_gold_rag -> verify_rag_vector_search`).

Full details (BigQuery schemas, corpus breakdown, environment variables, and remaining backlog) are in
[`docs/rag-architecture.md`](docs/rag-architecture.md).

```bash
uv venv --python 3.11 .venv && uv pip install --python .venv/bin/python -r requirements-rag.txt
scripts/run_rag.sh ingest
scripts/run_rag.sh query "What were the top 5 pickup zones by trip count and weighted tip % in 2024?"
scripts/run_rag.sh query --retrieve-only "composer_hitl_20261130a quality gate"
scripts/run_rag.sh chat
```

> Note: On GCP Free Trial accounts, Vertex AI Gemini generation (`gemini-3.8-flash`) can intermittently return
> `403 PERMISSION_DENIED` (`Access requires an eligible paid billing account`). You can either run `--retrieve-only`
> against BigQuery Vector Search, upgrade billing, or set `OPENROUTER_API_KEY` (default `openai/gpt-4o-mini`) or
> `GEMINI_API_KEY` in `.env` while keeping BigQuery + GCS + embeddings on GCP.

## Trial-account notes

- Global `CPUS_ALL_REGIONS` quota is 12 (regional quota alone is misleading). The Dataproc default
  `n2-highmem-8` uses 8 of the 12; E2 quota is 0 in `asia-south1`.
- Keep the Dataproc region equal to the bucket region (`asia-south1`) to avoid cross-region transfer charges
  and slowness.
- Check **Console -> Dataproc -> Clusters** is empty after runs.
