#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROFILE="full"

for arg in "$@"; do
  case "$arg" in
    --profile=full)
      PROFILE="full"
      ;;
    --profile=small)
      PROFILE="small"
      ;;
    *)
      echo "Usage: $0 [--profile=full|--profile=small]" >&2
      exit 1
      ;;
  esac
done

if ! command -v k6 >/dev/null 2>&1; then
  echo "ERROR: k6 is not installed or not in PATH." >&2
  exit 1
fi

if [[ "$PROFILE" == "small" ]]; then
  export BASE_URL="${BASE_URL:-http://localhost:8080}"
  export STORE_ID="${STORE_ID:-loadtest-store-1}"
  export PRODUCT_ID="${PRODUCT_ID:-loadtest-hot-item-1}"
  export STOCK="${STOCK:-50}"
  export USERS="${USERS:-100}"
  export VUS="${VUS:-25}"
  export DURATION="${DURATION:-15s}"
else
  export BASE_URL="${BASE_URL:-http://localhost:8080}"
  export STORE_ID="${STORE_ID:-loadtest-store-1}"
  export PRODUCT_ID="${PRODUCT_ID:-loadtest-hot-item-1}"
  export STOCK="${STOCK:-500}"
  export USERS="${USERS:-1000}"
  export VUS="${VUS:-150}"
  export DURATION="${DURATION:-45s}"
fi

SUMMARY_JSON="$(mktemp "${TMPDIR:-/tmp}/k6-summary-XXXXXX.json")"
trap 'rm -f "$SUMMARY_JSON"' EXIT

echo "Running k6 load test profile=${PROFILE} (BASE_URL=${BASE_URL}, STOCK=${STOCK}, USERS=${USERS}, VUS=${VUS}, DURATION=${DURATION})..."
set +e
k6 run --summary-export="$SUMMARY_JSON" "${SCRIPT_DIR}/flash_sale.js"
K6_EXIT=$?
set -e

RESULTS_FILE="${SCRIPT_DIR}/RESULTS.md"
TIMESTAMP_UTC="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"

extract_metric() {
  local key="$1"
  local field="$2"
  if command -v jq >/dev/null 2>&1; then
    jq -r ".metrics[\"${key}\"].values[\"${field}\"] // 0" "$SUMMARY_JSON"
  else
    node -e "
      const fs = require('fs');
      const d = JSON.parse(fs.readFileSync(process.argv[1], 'utf8'));
      const m = d.metrics && d.metrics[process.argv[2]];
      const v = m && m.values && m.values[process.argv[3]];
      process.stdout.write(String(v !== undefined ? v : 0));
    " "$SUMMARY_JSON" "$key" "$field"
  fi
}

CAT_P95="$(extract_metric "catalog_read_duration" "p(95)")"
CAT_P95_FMT="$(printf "%.2f" "$CAT_P95")"
CNT_200="$(extract_metric "status_200" "count")"
CNT_409="$(extract_metric "status_409" "count")"
CNT_429="$(extract_metric "status_429" "count")"
CNT_5XX="$(extract_metric "status_5xx" "count")"
CONFIRMED="$(extract_metric "confirmed_orders_total" "value")"
FINAL_STOCK="$(extract_metric "final_available_stock" "value")"
OVERSELL="$(extract_metric "oversell_count" "value")"

if [[ ! -f "$RESULTS_FILE" ]]; then
  cat <<'EOF' > "$RESULTS_FILE"
# Blinkut Flash Sale — k6 Load Test Results

| Timestamp (UTC) | Profile | Stock | Users | VUs | Duration | Catalog p95 (ms) | 200 OK | 409 Conflict | 429 Shed | 5xx Errors | Confirmed Orders | Final Stock | Oversell Count | Result |
| :--- | :--- | ---: | ---: | ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
EOF
fi

RESULT_BADGE="PASS"
if [[ "$K6_EXIT" -ne 0 ]]; then
  RESULT_BADGE="FAIL"
fi

echo "| ${TIMESTAMP_UTC} | ${PROFILE} | ${STOCK} | ${USERS} | ${VUS} | ${DURATION} | ${CAT_P95_FMT} | ${CNT_200} | ${CNT_409} | ${CNT_429} | ${CNT_5XX} | ${CONFIRMED} | ${FINAL_STOCK} | ${OVERSELL} | ${RESULT_BADGE} |" >> "$RESULTS_FILE"

echo "Wrote summary row to ${RESULTS_FILE} (exit=${K6_EXIT})"
exit "$K6_EXIT"
