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
CONSTRAINTS_PY="3.12"  # gcloud-aio-auth pin needs Python >=3.11.3; Debian 12 ships 3.11.2
PYDANTICAI_MODEL="google-cloud:gemini-3.8-flash"  # Vertex/Model API via the VM service account
VERTEX_LOCATION="$(md vertex-location 2>/dev/null || echo global)"
AF_HOME="/opt/airflow"

apt-get update -y
apt-get install -y python3-venv python3-dev build-essential curl
if ! command -v uv >/dev/null 2>&1; then
  curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh
fi

id airflow >/dev/null 2>&1 || useradd --system --create-home --home-dir "$AF_HOME" --shell /bin/bash airflow
mkdir -p "$AF_HOME/dags"
chown -R airflow:airflow "$AF_HOME"

NEEDS_VENV=1
if [ -x "$AF_HOME/venv/bin/python" ]; then
  if runuser -u airflow -- "$AF_HOME/venv/bin/python" -c 'import sys; raise SystemExit(0 if sys.version_info[:2] == (3, 12) else 1)'; then
    NEEDS_VENV=0
  fi
fi
if [ "$NEEDS_VENV" -eq 1 ]; then
  rm -rf "$AF_HOME/venv"
  runuser -u airflow -- uv venv --seed --python 3.12 "$AF_HOME/venv"
fi
INSTALLED_VERSION=""
if [ -x "$AF_HOME/venv/bin/python" ]; then
  INSTALLED_VERSION="$(runuser -u airflow -- "$AF_HOME/venv/bin/python" -c 'import importlib.metadata as m; print(m.version("apache-airflow"))' 2>/dev/null || true)"
fi
if [ "$INSTALLED_VERSION" != "$AIRFLOW_VERSION" ]; then
  runuser -u airflow -- "$AF_HOME/venv/bin/pip" install --upgrade pip
  runuser -u airflow -- "$AF_HOME/venv/bin/pip" install \
    "apache-airflow==${AIRFLOW_VERSION}" \
    apache-airflow-providers-google apache-airflow-providers-standard apache-airflow-providers-openlineage \
    "apache-airflow-providers-common-ai[google]" "pydantic-ai-slim[google]" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${CONSTRAINTS_PY}.txt"
fi

# Stable JWT secret: api-server, scheduler and task supervisors must verify the same token.
JWT_SECRET_FILE=/etc/airflow_jwt_secret
if [ ! -s "$JWT_SECRET_FILE" ]; then
  umask 077
  python3 -c 'import secrets; print(secrets.token_hex(32))' > "$JWT_SECRET_FILE"
  chown airflow:airflow "$JWT_SECRET_FILE"
  chmod 600 "$JWT_SECRET_FILE"
fi
JWT_SECRET="$(cat "$JWT_SECRET_FILE")"

cat > /etc/airflow.env <<EOF
AIRFLOW_HOME=${AF_HOME}
AIRFLOW__CORE__DAGS_FOLDER=${AF_HOME}/dags
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:///${AF_HOME}/airflow.db
PYTHONPATH=${AF_HOME}
AIRFLOW__CORE__LOAD_EXAMPLES=False
GCP_PROJECT_ID=${PROJECT_ID}
GCS_BUCKET=${BUCKET}
DATAPROC_REGION=${REGION}
GOOGLE_CLOUD_PROJECT=${PROJECT_ID}
GOOGLE_CLOUD_LOCATION=${VERTEX_LOCATION}
AIRFLOW__API_AUTH__JWT_SECRET=${JWT_SECRET}
AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT='{"conn_type":"google_cloud_platform","project":"${PROJECT_ID}"}'
AIRFLOW_CONN_PYDANTICAI_VERTEX_DEFAULT='{"conn_type":"pydanticai_vertex","extra":{"model":"${PYDANTICAI_MODEL}","project":"${PROJECT_ID}","location":"${VERTEX_LOCATION}"}}'
EOF

set -a
. /etc/airflow.env
set +a
runuser -u airflow -- env AIRFLOW_HOME="$AF_HOME" AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///${AF_HOME}/airflow.db" "$AF_HOME/venv/bin/airflow" config update --fix || true
runuser -u airflow -- env AIRFLOW_HOME="$AF_HOME" AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///${AF_HOME}/airflow.db" "$AF_HOME/venv/bin/airflow" db migrate
chown airflow:airflow "$AF_HOME/airflow.db"*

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

cat > "$AF_HOME/sync_gcs.py" <<'PY'
"""Sync DAGs and agent tools from GCS using the VM service account (no gcloud CLI needed)."""
import os
from pathlib import Path

from google.cloud import storage

root = Path(os.environ["AIRFLOW_HOME"])
bucket = storage.Client(project=os.environ["GCP_PROJECT_ID"]).bucket(os.environ["GCS_BUCKET"])
for prefix in ("dags", "agents", "rag"):
    dest = root / prefix
    dest.mkdir(parents=True, exist_ok=True)
    wanted = set()
    for blob in bucket.list_blobs(prefix=f"{prefix}/"):
        relative = blob.name[len(prefix) + 1:]
        if not relative or relative.endswith("/"):
            continue
        target = dest / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        blob.download_to_filename(str(target))
        wanted.add(target)
    for stale in dest.rglob("*"):
        if stale.is_file() and stale not in wanted:
            stale.unlink()
PY
chown airflow:airflow "$AF_HOME/sync_gcs.py"

cat > /etc/systemd/system/dag-sync.service <<EOF
[Unit]
Description=Sync DAGs from GCS

[Service]
Type=oneshot
User=airflow
EnvironmentFile=/etc/airflow.env
ExecStart=/bin/bash -c '${AF_HOME}/venv/bin/python ${AF_HOME}/sync_gcs.py || true'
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
