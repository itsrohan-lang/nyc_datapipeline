#!/usr/bin/env bash
# Creates the Compute Engine VM that runs Airflow. Safe to re-run.
# Usage: source .env && scripts/create_airflow_vm.sh
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT_ID="${GCP_PROJECT_ID:-project-d744f265-a9df-4eb3-b93}"
BUCKET="${GCS_BUCKET:-nyc_taxi_51124112026}"
REGION="${DATAPROC_REGION:-asia-south1}"  # bucket is ASIA-SOUTH1
ZONE="${VM_ZONE:-${REGION}-a}"
VM="${VM_NAME:-airflow-vm}"
MACHINE="${VM_MACHINE_TYPE:-n2-standard-2}"   # 2 vCPU / 8 GB; E2 quota is 0 in asia-south1
SA_NAME="airflow-runner"
SECRET_NAME="${GEMINI_SECRET_NAME:-gemini-api-key}"
METADATA="project-id=${PROJECT_ID},bucket=${BUCKET},region=${REGION},gemini-secret=${SECRET_NAME}"

gcloud config set project "$PROJECT_ID" >/dev/null
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
AF_SA="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
COMPUTE_SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

echo "==> Service account for Airflow (${AF_SA})"
gcloud iam service-accounts describe "$AF_SA" >/dev/null 2>&1 || \
  gcloud iam service-accounts create "$SA_NAME" --display-name="Airflow runner"

echo "==> Secret Manager secret ${SECRET_NAME}"
gcloud services enable secretmanager.googleapis.com >/dev/null
gcloud secrets describe "$SECRET_NAME" >/dev/null 2>&1 || \
  gcloud secrets create "$SECRET_NAME" --replication-policy=automatic >/dev/null
gcloud secrets add-iam-policy-binding "$SECRET_NAME" \
  --member="serviceAccount:${AF_SA}" --role="roles/secretmanager.secretAccessor" >/dev/null
if [ -z "$(gcloud secrets versions list "$SECRET_NAME" --format='value(name)' 2>/dev/null)" ]; then
  echo "    WARNING: ${SECRET_NAME} has no version yet; add the Gemini key before running the agents:"
  echo "    printf '%s' '\${GEMINI_API_KEY}' | gcloud secrets versions add ${SECRET_NAME} --data-file=-"
fi

# Create/delete Dataproc clusters and submit jobs
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${AF_SA}" --role="roles/dataproc.editor" --condition=None >/dev/null
# Read/write the data bucket
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${AF_SA}" --role="roles/storage.objectAdmin" >/dev/null
# Allow clusters to run as the default compute service account
gcloud iam service-accounts add-iam-policy-binding "$COMPUTE_SA" \
  --member="serviceAccount:${AF_SA}" --role="roles/iam.serviceAccountUser" >/dev/null

echo "==> Creating VM ${VM} in ${ZONE}"
if gcloud compute instances describe "$VM" --zone="$ZONE" >/dev/null 2>&1; then
  echo "    VM already exists; re-running its startup script"
  gcloud compute instances add-metadata "$VM" --zone="$ZONE" \
    --metadata="${METADATA}" \
    --metadata-from-file=startup-script=vm/startup.sh
  gcloud compute ssh "$VM" --zone="$ZONE" --command="sudo google_metadata_script_runner startup" || true
else
  gcloud compute instances create "$VM" --zone="$ZONE" \
    --machine-type="$MACHINE" \
    --image-family=debian-12 --image-project=debian-cloud \
    --boot-disk-size=30GB --boot-disk-type=pd-balanced \
    --service-account="$AF_SA" --scopes=cloud-platform \
    --metadata="${METADATA}" \
    --metadata-from-file=startup-script=vm/startup.sh
fi

cat <<EOF

VM is booting; the Airflow install takes ~5-8 minutes.

If the Gemini secret had no version, add it now and re-run the startup script to configure the LLM connection:
  printf '%s' 'YOUR_GEMINI_API_KEY' | gcloud secrets versions add ${SECRET_NAME} --data-file=-
  gcloud compute ssh ${VM} --zone ${ZONE} --command="sudo google_metadata_script_runner startup"

Watch progress:
  gcloud compute ssh ${VM} --zone ${ZONE} --command "sudo journalctl -u google-startup-scripts -f"

Open the UI (not exposed to the internet; use an SSH tunnel):
  gcloud compute ssh ${VM} --zone ${ZONE} -- -L 8080:localhost:8080
  then browse http://localhost:8080   (user: admin)

Admin password:
  gcloud compute ssh ${VM} --zone ${ZONE} --command "sudo cat /opt/airflow/standalone_admin_password.txt"
EOF
