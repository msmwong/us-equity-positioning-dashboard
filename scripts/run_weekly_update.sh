#!/usr/bin/env bash
set -euo pipefail

# Local weekly refresh runner with file logging (cron / launchd friendly)
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p logs
LOG_FILE="$ROOT_DIR/logs/weekly_update.log"

{
  echo "============================================================"
  echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] Starting weekly positioning refresh"
  python3 update_dashboard.py

  for arg in "$@"; do
    if [[ "$arg" == "--push" ]]; then
      git add data/positioning_data.json data/weekly_email.html index.html us_equity_positioning_dashboard.html
      if ! git diff --cached --quiet; then
        git commit -m "chore(data): weekly local US equity positioning update"
        git push origin main
      fi
    elif [[ "$arg" == "--email" ]]; then
      python3 scripts/send_email.py --attach us_equity_positioning_dashboard.html
    fi
  done
  echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] Completed successfully"
} 2>&1 | tee -a "$LOG_FILE"
