# NYC Taxi medallion on GCP (Dataproc + Airflow + GitHub Actions)

```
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
dags/nyc_taxi_dataproc_dag.py   download -> cluster -> staged pipeline -> validate -> review -> promote -> cleanup
scripts/                        setup_gcp.sh, run_local.sh, dataproc_once.sh
.github/workflows/ci-cd.yml     lint + tests + DAG check on every PR/push; deploy code to GCS on main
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
Uploads `src/`, creates a single-node cluster, runs pipeline + validate, and **always deletes the cluster** (also on failure).

## 4. Airflow DAG

```bash
pip install "apache-airflow==3.4.0" apache-airflow-providers-google apache-airflow-providers-standard \
  "apache-airflow-providers-common-ai[google]" "pydantic-ai-slim[google]"
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags
source .env && airflow standalone
```
Trigger `nyc_taxi_dataproc`. Params: `month` (`YYYY-MM`) and `force_rebuild` (rebuild even if nothing new).
Cluster per run: single node, `n2-highmem-8` by default (8 vCPU/64 GB, override `DATAPROC_MACHINE_TYPE`), deleted at the end, plus a 6 h auto-delete TTL as a safety net. Dataproc runs in `asia-south1` to match the bucket (E2 quota is zero there, so use N2). Silver writes 90 pickup days per batch by default (`SILVER_BATCH_DAYS`) to cut repeated Bronze scans.

Every validated run writes `gs://BUCKET/medallion/reports/<run_id>/report.json` with row counts by month, Silver rejection counts by filter, source columns per raw file, Dataproc job ids, the deployed Git SHA and a deterministic `quality_metrics.gate`. On a failed run, the `triage_failure` agent reads Dataproc job status/driver logs and that report through read-only, secret-scrubbing tools; it returns a structured, advisory `Diagnosis` and never changes data or makes pass/fail decisions.

On a successful run, Gold is first written to `gld_dim_taxi_zones_stage` / `gld_fact_trips_stage`. Two more read-only agents advise in parallel: `check_schema_drift` compares source columns with the canonical trip schema, and `review_data_quality` summarizes the report metrics. Both use Airflow 3 HITL review, so a human approves or rejects the advice in the UI. Only after both reviews are approved does `promote_gold` copy staged tables to the live Gold paths — and only if `quality_metrics.gate.passed` is true in the report. The agents never write data and their recommendation is never used as the gate. Offline evals: `python -m evals.triage_harness`. Live Gemini evals through Vertex/ADC (no cluster, saved logs only, token counts included): `python -m evals.live_triage --output evals/last_live.json`.

## 4b. Run Airflow on managed Cloud Composer

```bash
source .env && scripts/create_composer_env.sh
```
This creates/updates the Cloud Composer 3 environment `nyc-taxi-airflow` in `asia-south1` (small size, Airflow 3.3.1) using the `airflow-runner` service account. Composer supplies `google_cloud_default` through ADC, so no Airflow connection setup or VM is needed. The account already has Dataproc and bucket access; the script also grants `roles/composer.worker` for Composer and CI.

The script installs `apache-airflow-providers-common-ai[google]` and `pydantic-ai-slim[google]` from `composer-requirements.txt`, exports `AIRFLOW_CONN_PYDANTICAI_VERTEX_DEFAULT` with `google-cloud:gemini-3.8-flash`, and copies both `dags/*.py` and the `agents/` package into Composer's DAG bucket. HITL reviews appear in the Composer UI under **Required Actions**. Open the UI with:

```bash
gcloud composer environments describe nyc-taxi-airflow --location asia-south1 --format='value(config.airflowUri)'
```
`scripts/create_airflow_vm.sh` and `vm/startup.sh` are kept only as a self-managed fallback; the old `airflow-vm` is not required once Composer is validated.

## 5. CI/CD

* Pull request / push: ruff, pytest (local Spark), DAG import + wiring test.
* Push to `main`: copies `src/*.py` to `gs://BUCKET/code/<commit>/` and `gs://BUCKET/code/latest/` (the DAG runs `code/latest`), writes `git_sha.txt` beside them, copies `dags/*.py` and `agents/*.py` to the shared `gs://BUCKET/dags/` and `gs://BUCKET/agents/`, then copies both into the managed Composer DAG bucket.

## Trial-account notes

* Global `CPUS_ALL_REGIONS` quota is 12 (regional quota alone is misleading). The Dataproc default `n2-highmem-8` uses 8 of the 12; E2 quota is 0 in `asia-south1`.
* Keep the Dataproc region equal to the bucket region (`asia-south1`) to avoid cross-region transfer charges and slowness.
* Check **Console -> Dataproc -> Clusters** is empty after runs.
