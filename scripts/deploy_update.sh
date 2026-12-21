#!/usr/bin/env bash
# Pull the newest code on EC2 and restart the worker.
# Usage (from the repo folder):  bash scripts/deploy_update.sh
set -euo pipefail
cd "$(dirname "$0")/.."
git pull --ff-only
.venv/bin/pip install --quiet -r requirements.txt
sudo systemctl restart txn-worker
sudo systemctl --no-pager status txn-worker | head -n 15
