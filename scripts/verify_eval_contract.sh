#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${1:-${BASE_URL:-http://localhost:8080}}"
BASE_URL="${BASE_URL%/}"
WEBHOOK_SECRET="${PAYMENT_WEBHOOK_SECRET:-whsec_aiopen_r2_test}"
STORE_ID="${STORE_ID:-eval-verify-store-1}"
ALT_STORE_ID="${ALT_STORE_ID:-eval-verify-store-2}"
PRODUCT_ID="${PRODUCT_ID:-eval-verify-prod-1}"

for bin in curl node; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "ERROR: required tool '$bin' not found in PATH" >&2
    exit 1
  fi
done

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/blinkut-eval-XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT

pass() { echo "[PASS] $1"; }
fail() { echo "[FAIL] $1" >&2; exit 1; }

assert_status() {
  local method="$1" url="$2" want="$3"
  local code
  code="$(curl -sS -o "${TMP_DIR}/check.out" -w "%{http_code}" -X "$method" "$url")"
  if [[ "$code" != "$want" ]]; then
    fail "${method} ${url} returned HTTP ${code}, want ${want}: $(cat "${TMP_DIR}/check.out")"
  fi
}

echo "=== Blinkut Automated Eval Contract Verifier ==="
echo "Target: ${BASE_URL}"

# 1. Landing, Swagger UI, OpenAPI spec, Grafana health
assert_status GET "${BASE_URL}/" "200"
assert_status GET "${BASE_URL}/docs" "200"
assert_status GET "${BASE_URL}/openapi.yaml" "200"
if [[ "${SKIP_GRAFANA_CHECK:-false}" != "true" ]]; then
  assert_status GET "${BASE_URL}/grafana/api/health" "200"
  pass "1. /, /docs, /openapi.yaml, /grafana/api/health all returned 200 OK"
else
  pass "1. /, /docs, /openapi.yaml all returned 200 OK (Grafana check skipped)"
fi

# 2. Seed stock=10, users=50 via POST /api/eval/setup
SETUP_FILE="${TMP_DIR}/setup.json"
SETUP_CODE="$(curl -sS -o "$SETUP_FILE" -w "%{http_code}" -X POST "${BASE_URL}/api/eval/setup" \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"stock\":10,\"users\":50}")"
[[ "$SETUP_CODE" == "200" ]] || fail "2. POST /api/eval/setup returned ${SETUP_CODE}: $(cat "$SETUP_FILE")"

TOKEN_COUNT="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));console.log((d.users||[]).length)" "$SETUP_FILE")"
[[ "$TOKEN_COUNT" == "50" ]] || fail "2. Expected 50 user tokens, got ${TOKEN_COUNT}"
pass "2. POST /api/eval/setup seeded stock=10 and issued 50 JWTs"

# 3. Immediate Catalog read asserts stock == 10
CAT_FILE="${TMP_DIR}/catalog.json"
curl -sS "${BASE_URL}/api/stores/${STORE_ID}/products" > "$CAT_FILE"
CAT_STOCK="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));const p=(d.products||[]).find(x=>x.product_id===process.argv[2]);console.log(p?(p.available_qty??p.available_stock??-1):-1)" "$CAT_FILE" "$PRODUCT_ID")"
[[ "$CAT_STOCK" == "10" ]] || fail "3. Expected Catalog stock == 10, got ${CAT_STOCK}"
pass "3. GET /api/stores/${STORE_ID}/products returned available_qty == 10"

# 4. Fire 50 parallel POST /api/cart/reserve -> exactly 10 succeed, 40 get 409 or 429 (with Retry-After)
node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));for(const u of d.users) console.log(u.id+'|'+u.token);" "$SETUP_FILE" > "${TMP_DIR}/users.txt"

i=0
while IFS='|' read -r USER_ID TOKEN; do
  i=$((i + 1))
  (
    hdr="${TMP_DIR}/res_${i}.hdr"
    body="${TMP_DIR}/res_${i}.json"
    code="$(curl -sS -D "$hdr" -o "$body" -w "%{http_code}" -X POST "${BASE_URL}/api/cart/reserve" \
      -H "Content-Type: application/json" \
      -H "Authorization: Bearer ${TOKEN}" \
      -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"quantity\":1}" || echo "000")"
    res_id="$(node -e "try{const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));process.stdout.write(d.reservation_id||'')}catch{}" "$body")"
    has_ra="false"
    if grep -qi '^retry-after:' "$hdr"; then has_ra="true"; fi
    echo "${code}|${res_id}|${has_ra}|${TOKEN}" > "${TMP_DIR}/r_${i}.txt"
  ) &
done < "${TMP_DIR}/users.txt"
wait

OK_LIST=()
OK_TOKENS=()
FAIL_409_429=0
MISSING_RA=0
for f in "${TMP_DIR}"/r_*.txt; do
  IFS='|' read -r code res_id has_ra tok < "$f"
  if [[ "$code" == "200" && -n "$res_id" ]]; then
    OK_LIST+=("$res_id")
    OK_TOKENS+=("$tok")
  elif [[ "$code" == "409" ]]; then
    FAIL_409_429=$((FAIL_409_429 + 1))
  elif [[ "$code" == "429" ]]; then
    FAIL_409_429=$((FAIL_409_429 + 1))
    [[ "$has_ra" == "true" ]] || MISSING_RA=$((MISSING_RA + 1))
  else
    fail "4. Unexpected status ${code} in parallel reserve"
  fi
done

[[ "${#OK_LIST[@]}" -eq 10 ]] || fail "4. Expected exactly 10 reservations, got ${#OK_LIST[@]}"
[[ "$FAIL_409_429" -eq 40 ]] || fail "4. Expected 40 rejected (409/429), got ${FAIL_409_429}"
[[ "$MISSING_RA" -eq 0 ]] || fail "4. ${MISSING_RA} 429 responses lacked Retry-After header"
pass "4. 50 parallel reserves: exactly 10 succeeded (0 oversell), 40 returned 409/429"

# 5. Release 1 reservation -> stock increments by 1 and can be re-reserved
REL_RES_ID="${OK_LIST[0]}"
REL_TOK="${OK_TOKENS[0]}"
REL_CODE="$(curl -sS -o "${TMP_DIR}/rel.json" -w "%{http_code}" -X POST "${BASE_URL}/api/cart/release" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${REL_TOK}" \
  -d "{\"reservation_id\":\"${REL_RES_ID}\"}")"
[[ "$REL_CODE" == "200" ]] || fail "5. POST /api/cart/release returned ${REL_CODE}: $(cat "${TMP_DIR}/rel.json")"

sleep 0.5
curl -sS "${BASE_URL}/api/stores/${STORE_ID}/products" > "${TMP_DIR}/cat_rel.json"
REL_STOCK="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));const p=(d.products||[]).find(x=>x.product_id===process.argv[2]);console.log(p?(p.available_qty??-1):-1)" "${TMP_DIR}/cat_rel.json" "$PRODUCT_ID")"
[[ "$REL_STOCK" -ge 1 ]] || fail "5. Expected stock >= 1 after release, got ${REL_STOCK}"

RERES_CODE="$(curl -sS -o "${TMP_DIR}/reres.json" -w "%{http_code}" -X POST "${BASE_URL}/api/cart/reserve" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${REL_TOK}" \
  -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"quantity\":1}")"
[[ "$RERES_CODE" == "200" ]] || fail "5. Re-reserve after release returned ${RERES_CODE}: $(cat "${TMP_DIR}/reres.json")"
RERES_ID="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));console.log(d.reservation_id||'')" "${TMP_DIR}/reres.json")"
pass "5. Released reservation ${REL_RES_ID}, stock incremented (${REL_STOCK}), and re-reserved ${RERES_ID}"

# 6. Checkout twice with identical Idempotency-Key -> identical order.id
IDEM_KEY="eval-idem-$(date +%s)"
CHK_TOK="${OK_TOKENS[1]}"
CHK_RES="${OK_LIST[1]}"

CHK1_CODE="$(curl -sS -o "${TMP_DIR}/chk1.json" -w "%{http_code}" -X POST "${BASE_URL}/api/checkout" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${CHK_TOK}" \
  -H "Idempotency-Key: ${IDEM_KEY}" \
  -d "{\"reservation_id\":\"${CHK_RES}\",\"payment_method\":\"upi\"}")"
[[ "$CHK1_CODE" == "200" ]] || fail "6. First checkout returned ${CHK1_CODE}: $(cat "${TMP_DIR}/chk1.json")"

CHK2_CODE="$(curl -sS -o "${TMP_DIR}/chk2.json" -w "%{http_code}" -X POST "${BASE_URL}/api/checkout" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${CHK_TOK}" \
  -H "Idempotency-Key: ${IDEM_KEY}" \
  -d "{\"reservation_id\":\"${CHK_RES}\",\"payment_method\":\"upi\"}")"
[[ "$CHK2_CODE" == "200" ]] || fail "6. Duplicate checkout returned ${CHK2_CODE}: $(cat "${TMP_DIR}/chk2.json")"

ORD1_ID="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));console.log(d.id||d.order_id||'')" "${TMP_DIR}/chk1.json")"
ORD2_ID="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));console.log(d.id||d.order_id||'')" "${TMP_DIR}/chk2.json")"
[[ -n "$ORD1_ID" && "$ORD1_ID" == "$ORD2_ID" ]] || fail "6. Idempotency mismatch: ${ORD1_ID} != ${ORD2_ID}"
pass "6. Duplicate POST /api/checkout with same Idempotency-Key returned identical order ${ORD1_ID}"

sign_webhook() {
  local body="$1" secret="$2"
  node -e "
    const crypto = require('crypto');
    const ts = Math.floor(Date.now()/1000);
    const body = process.argv[1];
    const sig = crypto.createHmac('sha256', process.argv[2]).update(ts + '.' + body).digest('hex');
    process.stdout.write('t=' + ts + ',v1=' + sig);
  " "$body" "$secret"
}

# 7. Manually signed SUCCEEDED webhook -> GET /api/orders/:id == CONFIRMED
WH_OK_BODY="{\"webhook_id\":\"wh-ok-${ORD1_ID}\",\"order_id\":\"${ORD1_ID}\",\"payment_id\":\"pay-${ORD1_ID}\",\"status\":\"succeeded\"}"
WH_OK_SIG="$(sign_webhook "$WH_OK_BODY" "$WEBHOOK_SECRET")"
WH_OK_CODE="$(curl -sS -o "${TMP_DIR}/wh_ok.json" -w "%{http_code}" -X POST "${BASE_URL}/api/payments/webhook" \
  -H "Content-Type: application/json" \
  -H "X-Signature: ${WH_OK_SIG}" \
  -d "$WH_OK_BODY")"
[[ "$WH_OK_CODE" == "200" ]] || fail "7. Signed webhook returned ${WH_OK_CODE}: $(cat "${TMP_DIR}/wh_ok.json")"

ORD_STATUS=""
for _ in $(seq 1 15); do
  curl -sS -H "Authorization: Bearer ${CHK_TOK}" "${BASE_URL}/api/orders/${ORD1_ID}" > "${TMP_DIR}/ord1.json"
  ORD_STATUS="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));console.log(d.status||'')" "${TMP_DIR}/ord1.json")"
  [[ "$ORD_STATUS" == "CONFIRMED" ]] && break
  sleep 0.2
done
[[ "$ORD_STATUS" == "CONFIRMED" ]] || fail "7. Order ${ORD1_ID} status=${ORD_STATUS}, want CONFIRMED"
pass "7. Signed SUCCEEDED webhook transitioned order ${ORD1_ID} to CONFIRMED"

# 8. Tampered signature -> 401 Unauthorized
BAD_CODE="$(curl -sS -o /dev/null -w "%{http_code}" -X POST "${BASE_URL}/api/payments/webhook" \
  -H "Content-Type: application/json" \
  -H "X-Signature: t=$(date +%s),v1=0000000000000000000000000000000000000000000000000000000000000000" \
  -d "$WH_OK_BODY")"
[[ "$BAD_CODE" == "401" ]] || fail "8. Tampered webhook signature returned ${BAD_CODE}, want 401"
pass "8. Tampered webhook X-Signature rejected with 401 Unauthorized"

# 9. Signed FAILED webhook on another order -> reservation released & stock restored
FAIL_TOK="${OK_TOKENS[2]}"
FAIL_RES="${OK_LIST[2]}"
curl -sS -o "${TMP_DIR}/chk_fail.json" -X POST "${BASE_URL}/api/checkout" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${FAIL_TOK}" \
  -H "Idempotency-Key: eval-fail-$(date +%s)" \
  -d "{\"reservation_id\":\"${FAIL_RES}\",\"payment_method\":\"upi\"}" >/dev/null
FAIL_ORD_ID="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));console.log(d.id||d.order_id||'')" "${TMP_DIR}/chk_fail.json")"

WH_FAIL_BODY="{\"webhook_id\":\"wh-fail-${FAIL_ORD_ID}\",\"order_id\":\"${FAIL_ORD_ID}\",\"payment_id\":\"pay-fail\",\"status\":\"failed\",\"reason\":\"insufficient_funds\"}"
WH_FAIL_SIG="$(sign_webhook "$WH_FAIL_BODY" "$WEBHOOK_SECRET")"
WH_FAIL_CODE="$(curl -sS -o /dev/null -w "%{http_code}" -X POST "${BASE_URL}/api/payments/webhook" \
  -H "Content-Type: application/json" \
  -H "X-Signature: ${WH_FAIL_SIG}" \
  -d "$WH_FAIL_BODY")"
[[ "$WH_FAIL_CODE" == "200" ]] || fail "9. Signed FAILED webhook returned ${WH_FAIL_CODE}"

RESTORED=0
for _ in $(seq 1 20); do
  curl -sS "${BASE_URL}/api/stores/${STORE_ID}/products" > "${TMP_DIR}/cat_fail.json"
  RESTORED="$(node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));const p=(d.products||[]).find(x=>x.product_id===process.argv[2]);console.log(p?(p.available_qty??0):0)" "${TMP_DIR}/cat_fail.json" "$PRODUCT_ID")"
  [[ "$RESTORED" -ge 1 ]] && break
  sleep 0.25
done
[[ "$RESTORED" -ge 1 ]] || fail "9. Expected stock restored (>= 1) after failed webhook compensation, got ${RESTORED}"
pass "9. Signed FAILED webhook compensated order ${FAIL_ORD_ID} and restored stock (${RESTORED})"

# 10. AI Ops Copilot POST /api/ops/ask
OPS_CODE="$(curl -sS -o "${TMP_DIR}/ops.json" -w "%{http_code}" -X POST "${BASE_URL}/api/ops/ask" \
  -H "Content-Type: application/json" \
  -d '{"question":"why did checkout errors spike at 20:03?"}')"
[[ "$OPS_CODE" == "200" ]] || fail "10. POST /api/ops/ask returned ${OPS_CODE}: $(cat "${TMP_DIR}/ops.json")"
node -e "
  const d = JSON.parse(require('fs').readFileSync(process.argv[1], 'utf8'));
  if (!d.answer || !d.time_window || !d.service || !d.metrics_snapshot) process.exit(1);
" "${TMP_DIR}/ops.json" || fail "10. POST /api/ops/ask missing required fields: $(cat "${TMP_DIR}/ops.json")"
pass "10. POST /api/ops/ask returned structured grounded diagnostic JSON"

# 11. Bonus endpoints: smart reserve fallback & restock suggestions
curl -sS -o /dev/null -X POST "${BASE_URL}/api/eval/setup" \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"${ALT_STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"stock\":5,\"users\":1}"
curl -sS -o /dev/null -X POST "${BASE_URL}/api/eval/setup" \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"stock\":0,\"users\":1}"

SMART_CODE="$(curl -sS -o "${TMP_DIR}/smart.json" -w "%{http_code}" -X POST "${BASE_URL}/api/cart/reserve/smart" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${CHK_TOK}" \
  -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"quantity\":1,\"lat\":28.6139,\"lng\":77.2090}")"
[[ "$SMART_CODE" == "200" ]] || fail "11. POST /api/cart/reserve/smart returned ${SMART_CODE}: $(cat "${TMP_DIR}/smart.json")"
node -e "
  const d = JSON.parse(require('fs').readFileSync(process.argv[1], 'utf8'));
  if (!d.reservation_id || !d.fulfilled_store_id || d.fallback_used !== true) process.exit(1);
" "${TMP_DIR}/smart.json" || fail "11. Smart reserve response invalid: $(cat "${TMP_DIR}/smart.json")"

RESTOCK_CODE="$(curl -sS -o "${TMP_DIR}/restock.json" -w "%{http_code}" "${BASE_URL}/api/analytics/restock-suggestions")"
[[ "$RESTOCK_CODE" == "200" ]] || fail "11. GET /api/analytics/restock-suggestions returned ${RESTOCK_CODE}"
node -e "
  const d = JSON.parse(require('fs').readFileSync(process.argv[1], 'utf8'));
  if (!Array.isArray(d.suggestions)) process.exit(1);
" "${TMP_DIR}/restock.json" || fail "11. Restock suggestions missing suggestions array"
pass "11. Bonus endpoints /api/cart/reserve/smart and /api/analytics/restock-suggestions verified"

echo "=== ALL 11 EVAL CONTRACT CHECKS PASSED ==="
