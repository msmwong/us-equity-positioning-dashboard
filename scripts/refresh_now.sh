#!/usr/bin/env bash
set -euo pipefail

# On-demand manual refresh helper for US Equities Market Positioning Dashboard
# Usage:
#   ./scripts/refresh_now.sh                          # Local refresh only
#   ./scripts/refresh_now.sh --push                   # Local refresh + commit & push to main
#   ./scripts/refresh_now.sh --push --email           # Local refresh + push + send email
#   ./scripts/refresh_now.sh --remote                 # Trigger GitHub Actions cloud refresh
#   ./scripts/refresh_now.sh --remote --email --reason "Post-FOMC positioning check"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

REMOTE=false
PUSH=false
EMAIL=false
WATCH=true
REASON="manual on-demand refresh"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --remote) REMOTE=true; shift ;;
    --push) PUSH=true; shift ;;
    --email) EMAIL=true; shift ;;
    --no-watch) WATCH=false; shift ;;
    --reason) REASON="${2:-manual on-demand refresh}"; shift 2 ;;
    -h|--help)
      sed -n '3,10p' "$0"
      exit 0
      ;;
    *) echo "Unknown flag: $1" >&2; exit 1 ;;
  esac
done

if [[ "$REMOTE" == "true" ]]; then
  echo "Triggering GitHub Actions workflow weekly-update.yml (send_email=$EMAIL, reason='$REASON')..."
  gh workflow run weekly-update.yml \
    -f "send_email=$EMAIL" \
    -f "reason=$REASON"
  if [[ "$WATCH" == "true" ]]; then
    sleep 4
    RUN_ID="$(gh run list --workflow=weekly-update.yml --limit 1 --json databaseId --jq '.[0].databaseId')"
    if [[ -n "$RUN_ID" ]]; then
      echo "Watching run $RUN_ID..."
      gh run watch "$RUN_ID" --exit-status
    fi
  fi
  exit 0
fi

python3 update_dashboard.py

if [[ "$PUSH" == "true" ]]; then
  git add data/positioning_data.json data/weekly_email.html index.html us_equity_positioning_dashboard.html
  if git diff --cached --quiet; then
    echo "No data changes to commit."
  else
    git commit -m "chore(data): update US equity positioning dashboard (${REASON})"
    git push origin main
  fi
fi

if [[ "$EMAIL" == "true" ]]; then
  python3 scripts/send_email.py --attach us_equity_positioning_dashboard.html
fi
