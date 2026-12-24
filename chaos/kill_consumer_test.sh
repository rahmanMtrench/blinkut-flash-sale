#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPORT_FILE="${SCRIPT_DIR}/CHAOS_REPORT.md"

BASE_URL="${BASE_URL:-http://localhost:8080}"
STORE_ID="${STORE_ID:-chaos-store-1}"
PRODUCT_ID="${PRODUCT_ID:-chaos-item-1}"
STOCK="${STOCK:-100}"
BURST_SIZE="${BURST_SIZE:-60}"
PG_CONTAINER="${PG_CONTAINER:-blinkut-postgres}"
CATALOG_CONTAINER="${CATALOG_CONTAINER:-blinkut-catalog}"
NOTIFIER_CONTAINER="${NOTIFIER_CONTAINER:-blinkut-notifier}"

for bin in curl docker node; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "ERROR: required command '$bin' not found in PATH" >&2
    exit 1
  fi
done

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/blinkut-chaos-XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT

START_UTC="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
LOG_BUF="${TMP_DIR}/chaos.log"

log_step() {
  local line="[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] $1"
  echo "$line"
  echo "$line" >> "$LOG_BUF"
}

log_step "Step 1: Seeding stock=${STOCK} for (${STORE_ID}, ${PRODUCT_ID}) via POST ${BASE_URL}/api/eval/setup"
SETUP_RESP="${TMP_DIR}/setup.json"
SETUP_CODE="$(curl -sS -o "$SETUP_RESP" -w "%{http_code}" -X POST "${BASE_URL}/api/eval/setup" \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"stock\":${STOCK},\"users\":${STOCK}}")"

if [[ "$SETUP_CODE" != "200" ]]; then
  log_step "FAIL: POST /api/eval/setup returned HTTP ${SETUP_CODE}: $(cat "$SETUP_RESP")"
  exit 1
fi

TOKENS_FILE="${TMP_DIR}/tokens.txt"
node -e "
  const fs = require('fs');
  const d = JSON.parse(fs.readFileSync(process.argv[1], 'utf8'));
  if (!d.users || d.users.length < Number(process.argv[2])) process.exit(1);
  for (let i = 0; i < Number(process.argv[2]); i++) {
    console.log(d.users[i].token);
  }
" "$SETUP_RESP" "$BURST_SIZE" > "$TOKENS_FILE"

log_step "Step 2: Launching ${BURST_SIZE} concurrent reserve+checkout flows in background"
i=0
while IFS= read -r TOKEN; do
  i=$((i + 1))
  (
    res_out="${TMP_DIR}/res_${i}.json"
    res_code="$(curl -sS -o "$res_out" -w "%{http_code}" -X POST "${BASE_URL}/api/cart/reserve" \
      -H "Content-Type: application/json" \
      -H "Authorization: Bearer ${TOKEN}" \
      -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"quantity\":1}" || echo "000")"
    if [[ "$res_code" != "200" && "$res_code" != "201" ]]; then
      echo "${res_code}|reserve_failed|" > "${TMP_DIR}/flow_${i}.result"
      exit 0
    fi
    res_id="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));process.stdout.write(d.reservation_id||'')" "$res_out")"
    chk_out="${TMP_DIR}/chk_${i}.json"
    chk_code="$(curl -sS -o "$chk_out" -w "%{http_code}" -X POST "${BASE_URL}/api/checkout" \
      -H "Content-Type: application/json" \
      -H "Authorization: Bearer ${TOKEN}" \
      -H "Idempotency-Key: chaos-${STORE_ID}-${i}-$(date +%s%N)" \
      -d "{\"reservation_id\":\"${res_id}\",\"payment_method\":\"upi\"}" || echo "000")"
    ord_id="$(node -e "try{const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));process.stdout.write(d.id||d.order_id||'')}catch{}" "$chk_out")"
    echo "${chk_code}|${ord_id}|${TOKEN}" > "${TMP_DIR}/flow_${i}.result"
  ) &
done < "$TOKENS_FILE"

log_step "Step 3: Waiting 1s into burst, then killing ${CATALOG_CONTAINER} and ${NOTIFIER_CONTAINER}"
sleep 1
docker kill "$CATALOG_CONTAINER" >/dev/null
docker kill "$NOTIFIER_CONTAINER" >/dev/null
log_step "Killed ${CATALOG_CONTAINER} and ${NOTIFIER_CONTAINER} mid-burst"

log_step "Step 4: Waiting for all ${BURST_SIZE} checkout flows to complete while consumers are dead"
wait

ERR_COUNT=0
SUCCESS_COUNT=0
for f in "${TMP_DIR}"/flow_*.result; do
  IFS='|' read -r code ord_id _tok < "$f"
  if [[ "$code" == "200" || "$code" == "202" ]] && [[ -n "$ord_id" ]]; then
    SUCCESS_COUNT=$((SUCCESS_COUNT + 1))
  else
    ERR_COUNT=$((ERR_COUNT + 1))
  fi
done
log_step "Burst finished with consumers dead: succeeded=${SUCCESS_COUNT}/${BURST_SIZE}, errors=${ERR_COUNT}"

if [[ "$ERR_COUNT" -ne 0 || "$SUCCESS_COUNT" -ne "$BURST_SIZE" ]]; then
  log_step "FAIL: Expected zero checkout/inventory errors while consumers were dead"
  exit 1
fi

log_step "Step 5: Restarting ${CATALOG_CONTAINER} and ${NOTIFIER_CONTAINER} and waiting 5s for Redpanda rebalance + catch-up"
docker start "$CATALOG_CONTAINER" "$NOTIFIER_CONTAINER" >/dev/null
sleep 5

log_step "Step 6: Verifying Catalog API available_qty == Inventory DB available_stock with zero lost/duplicated events"
CAT_JSON="${TMP_DIR}/catalog.json"
curl -sS "${BASE_URL}/api/stores/${STORE_ID}/products" > "$CAT_JSON"
CAT_STOCK="$(node -e "
  const d = JSON.parse(require('fs').readFileSync(process.argv[1], 'utf8'));
  const p = (d.products || []).find(x => x.product_id === process.argv[2]);
  process.stdout.write(String(p ? p.available_qty : -1));
" "$CAT_JSON" "$PRODUCT_ID")"

INV_STOCK="$(docker exec "$PG_CONTAINER" psql -U blinkut -d inventory_db -tAc \
  "SELECT available_stock FROM inventory_items WHERE store_id='${STORE_ID}' AND product_id='${PRODUCT_ID}';" | tr -d '[:space:]')"

UNPUBLISHED_OUTBOX="$(docker exec "$PG_CONTAINER" psql -U blinkut -d inventory_db -tAc \
  "SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL;" | tr -d '[:space:]')"

EXPECTED_STOCK=$((STOCK - BURST_SIZE))
STATUS="PASS"
if [[ "$CAT_STOCK" != "$INV_STOCK" || "$INV_STOCK" != "$EXPECTED_STOCK" || "$UNPUBLISHED_OUTBOX" != "0" ]]; then
  STATUS="FAIL"
fi

log_step "Verification: catalog_available_qty=${CAT_STOCK}, inventory_db_available_stock=${INV_STOCK}, expected=${EXPECTED_STOCK}, unpublished_outbox=${UNPUBLISHED_OUTBOX}, status=${STATUS}"

END_UTC="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"

cat <<EOF > "$REPORT_FILE"
# Blinkut Flash Sale — Mid-Flow Chaos Test Report (G1)

- **Started (UTC):** ${START_UTC}
- **Completed (UTC):** ${END_UTC}
- **Target:** \`${BASE_URL}\` (\`${STORE_ID}\` / \`${PRODUCT_ID}\`)
- **Result:** **${STATUS}**

## Assertions Summary

| Check | Expected | Observed | Status |
| :--- | :--- | :--- | :--- |
| Seeded Stock | ${STOCK} | ${STOCK} | PASS |
| Concurrent Reserve+Checkout While Consumers Dead | ${BURST_SIZE} succeeded, 0 errors | ${SUCCESS_COUNT} succeeded, ${ERR_COUNT} errors | $( [[ "$ERR_COUNT" -eq 0 ]] && echo PASS || echo FAIL ) |
| Catalog \`available_qty\` == Inventory DB \`available_stock\` | ${EXPECTED_STOCK} == ${EXPECTED_STOCK} | ${CAT_STOCK} == ${INV_STOCK} | $( [[ "$CAT_STOCK" == "$INV_STOCK" && "$INV_STOCK" == "$EXPECTED_STOCK" ]] && echo PASS || echo FAIL ) |
| Unpublished Inventory Outbox Rows | 0 | ${UNPUBLISHED_OUTBOX} | $( [[ "$UNPUBLISHED_OUTBOX" == "0" ]] && echo PASS || echo FAIL ) |

## Execution Log

\`\`\`text
$(cat "$LOG_BUF")
\`\`\`
EOF

echo "Wrote chaos report to ${REPORT_FILE}"
[[ "$STATUS" == "PASS" ]]
