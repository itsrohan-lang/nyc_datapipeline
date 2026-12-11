#!/usr/bin/env bash
# Creates/updates the managed Cloud Composer 3 environment for the NYC taxi pipeline.
# Usage: source .env && scripts/create_composer_env.sh
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT_ID="${GCP_PROJECT_ID:-project-d744f265-a9df-4eb3-b93}"
BUCKET="${GCS_BUCKET:-nyc_taxi_51124112026}"
REGION="${COMPOSER_REGION:-${DATAPROC_REGION:-asia-south1}}"
ENV="${COMPOSER_ENV:-nyc-taxi-airflow}"
SA_NAME="${COMPOSER_SA_NAME:-airflow-runner}"
SA="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
DEPLOY_SA="github-deployer@${PROJECT_ID}.iam.gserviceaccount.com"
IMAGE="${COMPOSER_IMAGE:-composer-3-airflow-3.3.1-build.10}"
MODEL="${COMPOSER_MODEL:-google-cloud:gemini-3.8-flash}"
VERTEX_LOCATION="${VERTEX_LOCATION:-global}"

gcloud config set project "$PROJECT_ID" >/dev/null
gcloud services enable composer.googleapis.com container.googleapis.com sqladmin.googleapis.com >/dev/null

echo "==> Composer worker IAM"
for member in "serviceAccount:${SA}" "serviceAccount:${DEPLOY_SA}"; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="$member" --role="roles/composer.worker" --condition=None >/dev/null
done

# gcloud uses '^|^' to avoid treating the JSON connection's commas as list separators.
ENV_VARS="^|^GCP_PROJECT_ID=${PROJECT_ID}|NYC_TAXI_BUCKET=${BUCKET}|DATAPROC_REGION=${DATAPROC_REGION:-${REGION}}|AIRFLOW_CONN_PYDANTICAI_VERTEX_DEFAULT={\"conn_type\":\"pydanticai_vertex\",\"extra\":{\"model\":\"${MODEL}\",\"project\":\"${PROJECT_ID}\",\"location\":\"${VERTEX_LOCATION}\"}}"

if ! gcloud composer environments describe "$ENV" --location "$REGION" >/dev/null 2>&1; then
  echo "==> Creating Composer 3 environment ${ENV} (${IMAGE})"
  gcloud composer environments create "$ENV" \
    --location "$REGION" \
    --image-version "$IMAGE" \
    --environment-size small \
    --service-account "$SA" \
    --network default \
    --env-variables="$ENV_VARS" \
    --quiet
else
  echo "==> Composer environment ${ENV} already exists"
  if ! UPDATE_OUT=$(gcloud composer environments update "$ENV" --location "$REGION" \
    --update-env-variables="$ENV_VARS" --quiet 2>&1); then
    if printf '%s' "$UPDATE_OUT" | grep -q "does not result in any change"; then
      echo "==> Environment variables already current"
    else
      printf '%s\n' "$UPDATE_OUT" >&2
      exit 1
    fi
  fi
fi

echo "==> Installing agent dependencies"
gcloud composer environments update "$ENV" --location "$REGION" \
  --update-pypi-packages-from-file=composer-requirements.txt --quiet

echo "==> Deploying DAGs, agent tools, and RAG package"
DAGS_PREFIX="$(gcloud composer environments describe "$ENV" --location "$REGION" --format='value(config.dagGcsPrefix)')"
gcloud storage cp dags/*.py "${DAGS_PREFIX}/"
gcloud storage cp agents/*.py "${DAGS_PREFIX}/agents/"
gcloud storage cp rag/*.py "${DAGS_PREFIX}/rag/"

cat <<EOF

Managed Airflow environment: ${ENV}
Location: ${REGION}
Composer image: ${IMAGE}
DAGs: ${DAGS_PREFIX}

Open the UI with:
  gcloud composer environments describe ${ENV} --location ${REGION} --format='value(config.airflowUri)'
EOF
