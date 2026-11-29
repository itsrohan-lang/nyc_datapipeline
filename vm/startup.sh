#!/usr/bin/env bash
# Compute Engine startup script (runs as root on every boot, idempotent).
# Installs Airflow 3.4.0 in a venv, runs `airflow standalone` as a systemd service, and pulls
# DAGs and agent tools from gs://BUCKET/{dags,agents} every minute (CI/CD publishes them there).
# Settings come from instance metadata: project-id, bucket, region.
set -euo pipefail

md() { curl -fsS -H "Metadata-Flavor: Google" "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1"; }
PROJECT_ID="$(md project-id)"
BUCKET="$(md bucket)"
REGION="$(md region)"

AIRFLOW_VERSION="3.4.0"
CONSTRAINTS_PY="3.11"  # Debian 12 system Python; Airflow 3.4 constraints do not include 3.10
PYDANTICAI_MODEL="google:gemini-2.5-flash"
GEMINI_API_KEY="$(md gemini-api-key 2>/dev/null || true)"
AF_HOME="/opt/airflow"

apt-get update -y
apt-get install -y python3-venv python3-dev build-essential

id airflow >/dev/null 2>&1 || useradd --system --create-home --home-dir "$AF_HOME" --shell /bin/bash airflow
mkdir -p "$AF_HOME/dags"
chown -R airflow:airflow "$AF_HOME"

INSTALLED_VERSION=""
if [ -x "$AF_HOME/venv/bin/python" ]; then
  INSTALLED_VERSION="$(runuser -u airflow -- "$AF_HOME/venv/bin/python" -c 'import importlib.metadata as m; print(m.version("apache-airflow"))' 2>/dev/null || true)"
fi
if [ ! -x "$AF_HOME/venv/bin/airflow" ]; then
  runuser -u airflow -- python3 -m venv "$AF_HOME/venv"
fi
if [ "$INSTALLED_VERSION" != "$AIRFLOW_VERSION" ]; then
  runuser -u airflow -- "$AF_HOME/venv/bin/pip" install --upgrade pip
  runuser -u airflow -- "$AF_HOME/venv/bin/pip" install \
    "apache-airflow==${AIRFLOW_VERSION}" \
    apache-airflow-providers-google apache-airflow-providers-standard apache-airflow-providers-openlineage \
    "apache-airflow-providers-common-ai[google]" "pydantic-ai-slim[google]" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${CONSTRAINTS_PY}.txt"
fi

cat > /etc/airflow.env <<EOF
AIRFLOW_HOME=${AF_HOME}
AIRFLOW__CORE__DAGS_FOLDER=${AF_HOME}/dags
PYTHONPATH=${AF_HOME}
AIRFLOW__CORE__LOAD_EXAMPLES=False
GCP_PROJECT_ID=${PROJECT_ID}
GCS_BUCKET=${BUCKET}
DATAPROC_REGION=${REGION}
EOF

if [ -n "${GEMINI_API_KEY}" ]; then
  cat >> /etc/airflow.env <<EOF
AIRFLOW_CONN_PYDANTICAI_DEFAULT='{"conn_type":"pydanticai","password":"${GEMINI_API_KEY}","extra":{"model":"${PYDANTICAI_MODEL}"}}'
EOF
fi

set -a
. /etc/airflow.env
set +a
runuser -u airflow -- env AIRFLOW_HOME="$AF_HOME" "$AF_HOME/venv/bin/airflow" config update --fix
runuser -u airflow -- env AIRFLOW_HOME="$AF_HOME" "$AF_HOME/venv/bin/airflow" db migrate

cat > /etc/systemd/system/airflow.service <<EOF
[Unit]
Description=Apache Airflow (standalone)
After=network-online.target
Wants=network-online.target

[Service]
User=airflow
EnvironmentFile=/etc/airflow.env
Environment="PATH=${AF_HOME}/venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/snap/bin"
WorkingDirectory=${AF_HOME}
ExecStart=${AF_HOME}/venv/bin/airflow standalone
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

cat > /etc/systemd/system/dag-sync.service <<EOF
[Unit]
Description=Sync DAGs from GCS

[Service]
Type=oneshot
User=airflow
EnvironmentFile=/etc/airflow.env
ExecStart=/bin/bash -c 'gcloud storage rsync --recursive --delete-unmatched-destination-objects gs://\${GCS_BUCKET}/dags ${AF_HOME}/dags || true; gcloud storage rsync --recursive --delete-unmatched-destination-objects gs://\${GCS_BUCKET}/agents ${AF_HOME}/agents || true'
EOF

cat > /etc/systemd/system/dag-sync.timer <<EOF
[Unit]
Description=Sync DAGs from GCS every minute

[Timer]
OnBootSec=20s
OnUnitActiveSec=60s

[Install]
WantedBy=timers.target
EOF

systemctl daemon-reload
systemctl enable --now dag-sync.timer airflow.service
echo "Airflow startup finished"
