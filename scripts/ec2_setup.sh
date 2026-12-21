#!/usr/bin/env bash
# One-time setup on the EC2 instance. Safe to run again.
# Usage (from the repo folder):  bash scripts/ec2_setup.sh
set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -d .venv ]; then
  python3 -m venv .venv
  echo "created .venv"
else
  echo ".venv exists"
fi
.venv/bin/pip install --quiet --upgrade pip
.venv/bin/pip install --quiet -r requirements.txt -r requirements-dev.txt
echo "installed requirements"

if [ ! -f .env ]; then
  cp .env.example .env
  echo "created .env from .env.example"
else
  echo ".env exists (not changed)"
fi

cat <<'MSG'

Next steps:
  1. Edit .env and fill in QUEUE_URL, DLQ_URL and ALERT_TOPIC_ARN
     (AWS_REGION=ap-southeast-2; the table names already have the right defaults).
     No access keys are needed: boto3 uses the instance's IAM role.
  2. Check the resources:   .venv/bin/python scripts/check_aws.py
  3. Run the unit tests:    .venv/bin/pytest -m "not integration"
  4. Install the service:   sudo cp deploy/txn-worker.service /etc/systemd/system/
                            sudo systemctl daemon-reload
                            sudo systemctl enable --now txn-worker
MSG
