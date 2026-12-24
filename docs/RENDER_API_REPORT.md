# Blinkut Flash Sale — Live Render Deployment API & Verification Report

**Target Deployment:** `https://blinkut-flash-sale-9opw.onrender.com`  
**Stack:** Render Free Web Service (`cmd/allinone` Docker container) + Aiven Free Tier (`PostgreSQL`, `Apache Kafka` TLS/`SCRAM-SHA-256`, `Valkey` `rediss://`) + Google Gemini (`gemini-3.5-flash-lite`)  
**Verified At:** `2026-12-24T14:58:45Z` – `2026-12-24T14:59:17Z`

---

## 1. Executive Summary

| Verification Suite | Outcome | Notes |
| :--- | :--- | :--- |
| **11-Point Eval Contract (`verify_eval_contract.sh`)** | **PASS (11/11)** | Duration: `50s`, `SKIP_GRAFANA_CHECK=true`. Verified 0 oversell, release/re-reserve, idempotency, signed/tampered webhooks, AI Ops, smart reserve, restock. |
| **Live HTTP, Ops, MCP & Negative-Path Sweep** | **PASS (29/29)** | Every endpoint echoed `X-Correlation-ID`. Confirmed `200`, `400`, `401`, `403`, `404`, `409`, `429` (`Retry-After: 1`), and `503` (disabled Grafana). |
| **k6 Load Test (`--profile=small`)** | **0 Oversell** | `50/50` orders confirmed, `0` oversell, `100%` `reserve`/`checkout` non-5xx; WAN `catalog_read_duration` p95 = `472.21ms` (see [loadtest/RESULTS.md](../loadtest/RESULTS.md)). |

> **Note on the earlier `504` on `POST /api/eval/setup`:** Immediately after a Render deploy/cold start, Aiven Kafka's `catalog-projector` consumer group takes a few seconds to rebalance. Once balanced, `POST /api/eval/setup` completed in `1438ms` (`200 OK`) and passed both the 11-point contract test and the full API sweep.

---

## 2. 11-Point Automated Contract Verifier Results

Command:
```powershell
$env:SKIP_GRAFANA_CHECK = "true"
& "C:\Program Files\Git\bin\bash.exe" ./scripts/verify_eval_contract.sh https://blinkut-flash-sale-9opw.onrender.com
```

| # | Check | Result |
| :-: | :--- | :--- |
| 1 | `GET /`, `GET /docs`, `GET /openapi.yaml` | **PASS** (`200 OK`) |
| 2 | `POST /api/eval/setup` (`stock=10`, `users=50`) | **PASS** (`200 OK`, 50 JWTs issued) |
| 3 | `GET /api/stores/eval-verify-store-1/products` | **PASS** (`available_qty == 10`) |
| 4 | 50 parallel `POST /api/cart/reserve` | **PASS** (10 succeeded, 0 oversell, 40 returned `409`/`429`) |
| 5 | `POST /api/cart/release` + re-reserve | **PASS** (stock incremented & re-reserved) |
| 6 | Duplicate `POST /api/checkout` with same `Idempotency-Key` | **PASS** (identical order ID `80fc4333-ad01-473c-b3b6-7644af1cd75e`) |
| 7 | Signed `succeeded` webhook → `GET /api/orders/:id` | **PASS** (`CONFIRMED`) |
| 8 | Tampered webhook `X-Signature` | **PASS** (`401 Unauthorized`) |
| 9 | Signed `failed` webhook compensation | **PASS** (order `d724be26-223e-4abb-9b09-6c96a459e6a2` compensated, stock restored to `1`) |
| 10 | `POST /api/ops/ask` | **PASS** (structured diagnostic JSON) |
| 11 | `POST /api/cart/reserve/smart` & `GET /api/analytics/restock-suggestions` | **PASS** (`200 OK`) |

---

## 3. Complete Live Render Endpoint Matrix

| Endpoint | Test Case | Status | Latency | Key Observation |
| :--- | :--- | :---: | :---: | :--- |
| `GET /` | Live Ops Console | `200` | `332ms` | `X-Correlation-ID` present |
| `GET /docs` | Swagger UI | `200` | `203ms` | Served HTML UI *(push commit `af0d476` so "Try it out" defaults to `/`)* |
| `GET /openapi.yaml` | OpenAPI 3.1.0 spec | `200` | `132ms` | Valid YAML |
| `GET /healthz` | Liveness probe | `200` | `347ms` | `{"status":"ok"}` |
| `GET /readyz` | Readiness probe | `200` | `139ms` | `{"status":"ready"}` |
| `GET /metrics` | Prometheus RED metrics | `200` | `125ms` | Exposes Gateway & bulkhead metrics |
| `GET /grafana` | `GRAFANA_URL=disabled` | `503` | `138ms` | Expected until `4c68622` is pushed + `GRAFANA_URL` set |
| `GET /api/ops/health` | 6-service health check | `200` | `137ms` | All 6 (`aiops`, `catalog`, `checkout`, `gateway`, `inventory`, `notifier`) `"up"` (`0–1ms`) |
| `POST /api/ops/ask` | Valid question (Gemini) | `200` | `2214ms` | Live `gemini-3.5-flash-lite` telemetry synthesis |
| `POST /api/ops/ask` | Empty question | `400` | `139ms` | `{"error":"aiops: question must not be empty"}` |
| `POST /mcp/sse` | `tools/list` | `200` | `130ms` | Lists `query_error_spikes`, `trace_correlation_id`, `get_system_health` |
| `POST /mcp/sse` | `get_system_health` | `200` | `124ms` | `"overall_status": "healthy"` |
| `POST /mcp/sse` | `query_error_spikes` | `200` | `119ms` | Returns `metrics_snapshot` + `top_errors` |
| `POST /api/eval/setup` | Seed `render-audit-store` | `200` | `1438ms` | Synced Catalog & issued 2 JWTs |
| `GET /api/eval/stats` | Reconciled stats | `200` | `452ms` | Inventory, Checkout, Catalog counts |
| `GET /api/stores/store-1/products` | Seeded store | `200` | `290ms` | Returns projected store products |
| `GET /api/stores/nonexistent-render-999/products` | Missing store | `404` | `208ms` | `{"error":"store not found"}` |
| `GET /api/analytics/restock-suggestions` | Velocity restock ETA | `200` | `141ms` | Ordered `suggestions` array |
| `POST /api/cart/reserve` | Missing JWT | `401` | `201ms` | `unauthorized` |
| `POST /api/cart/reserve` | Excess qty (`999`) | `409` | `369ms` | `{"error":"out_of_stock"}` |
| `POST /api/cart/reserve` | Valid reserve (`qty=1`) | `200` | `473ms` | `reservation_id` returned |
| `POST /api/cart/reserve` | 22-req burst (1 user) | `200` / `429` | — | `16` succeeded, `6` rate-limited (`Retry-After: 1`) |
| `POST /api/cart/release` | Release + repeat release | `200` / `200` | `366ms` / `356ms` | Idempotent `{"status":"RELEASED"}` |
| `POST /api/checkout` | Missing `Idempotency-Key` | `400` | `317ms` | `{"error":"checkout: idempotency key is required"}` |
| `POST /api/checkout` | Valid checkout | `200` | `520ms` | `status: "PAYMENT_PENDING"` |
| `GET /api/orders/:id` | Owner after auto-webhook | `200` | `370ms` | Auto-transitioned to `CONFIRMED` |
| `GET /api/orders/:id` | Non-owner JWT | `403` | `480ms` | `{"error":"checkout: order does not belong to user"}` |
| `GET /api/orders/:id` | Non-existent UUID | `404` | `240ms` | `{"error":"checkout: order not found"}` |

---

## 4. Pending Push to Sync Recent Commits to Render

3 commits on local `main` are ready to push from your terminal (`rahmanMtrench` GitHub account):
- `4c68622` — `/grafana` external HTTPS redirect support
- `daf18d0` — `loadtest/RESULTS.md` live Render k6 summary
- `af0d476` — `api/openapi.yaml` relative `/` server URL for Swagger UI `/docs`
