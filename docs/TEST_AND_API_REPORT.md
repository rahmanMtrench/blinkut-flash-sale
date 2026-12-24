# Blinkut Flash Sale — Complete Test, Gemini AI Ops & API Verification Report

**Test Environment:** Windows 11 (`go1.26.0 windows/amd64`), `.env` connected to Aiven Free Tier (`PostgreSQL`, `Apache Kafka` over TLS + `SCRAM-SHA-256`, `Valkey` over `rediss://`) + live Google `GEMINI_API_KEY` (`gemini-3.5-flash-lite`), launched via `scripts/dev_local.ps1` (Gateway on `http://localhost:8090`, internal services on `127.0.0.1:18081–18085`).

---

## 1. Executive Summary

| Suite / Area | Command / Target | Outcome | Notes |
| :--- | :--- | :--- | :--- |
| **Go Unit Tests & Vet** | `go test -count=1 ./...` & `go vet ./...` | **PASS** (37/37 packages) | Ran after final edit (`exit 0`, 17s). Postgres integration tests skip cleanly when `*_DB_URL` is unset. |
| **Live Postgres Integration** | `go test -p 1 -count=1 -v ./internal/*/adapters/postgres` | **PASS** (7/7 tests) | Sequential `-p 1` fits Aiven Free Tier's `max_connections=20` limit (parallel `-p >1` hit `SQLSTATE 53300`). |
| **11-Point Eval Contract** | `SKIP_GRAFANA_CHECK=true ./scripts/verify_eval_contract.sh http://localhost:8090` | **PASS** (11/11 checks) | Zero oversell across 50 parallel reservations, release/re-reserve, idempotent checkout, signed/tampered webhooks, AI Ops, smart reserve, restock. |
| **Live Gemini AI Ops (`/api/ops/ask`)** | `POST /api/ops/ask` (live stack + JSONL incident logs) | **PASS** | Updated default Gemini model from retired `gemini-2.0-flash` (404) to `gemini-3.5-flash-lite` + `10s` timeout. Verified live Gemini synthesis citing exact error counts, codes, and cross-service correlation IDs. |
| **MCP Server (HTTP SSE + `stdio`)** | `GET /mcp/sse`, `POST /mcp/sse`, `aiops.exe --transport=stdio` | **PASS** | Verified SSE stream (`text/event-stream`), `tools/list`, `get_system_health`, `query_error_spikes`, and `trace_correlation_id`. |
| **HTTP & Error-Path Matrix** | 25+ endpoint checks on `http://localhost:8090` | **PASS** | Verified `200`, `400`, `401`, `403`, `404`, `409`, `429` (`Retry-After: 1`), `503` (disabled Grafana), and `X-Correlation-ID`. |
| **CLI Utilities** | `migrate.exe`, `seed.exe`, `replay.exe` | **PASS** | `migrate` auto-created 3 DBs + 4 topics; `seed` populated 500 stores / 20 products / 10,000 stock rows (50,000 units); `replay --mode=replay-dlq --dry-run` verified 0 DLQ items. |
| **k6 Load Test** | `loadtest/run.sh` | **Not Run** | `k6` is not installed on this Windows host (`winget install k6.k6 --source winget`). |
| **Docker Chaos Test** | `chaos/kill_consumer_test.sh` | **Not Run** | Requires Docker Desktop (`docker` CLI not installed on this host). |

---

## 2. Gemini AI Ops Findings & Live Verification

### Model Retirement Discovery & Fix
- `internal/aiops/adapters/llm/synthesizer.go` previously defaulted to `gemini-2.0-flash` with a `5s` timeout. Because `Synthesize()` catches LLM errors and falls back to `DeterministicSynthesize()`, probing with a live `GEMINI_API_KEY` showed `gemini-2.0-flash` returning `HTTP 404` (`no longer available`), silently forcing deterministic fallback.
- Testing live `generateContent` endpoints on the provided API key confirmed:
  - `gemini-3.5-flash-lite`: **`HTTP 200 OK` in `1675ms`**
  - `gemini-3.8-flash` & `gemini-flash-latest`: timed out `>15s`
- **Fix applied:** Updated default `GeminiModel` to `gemini-3.5-flash-lite` and default LLM timeout to `10s` (`AIOPS_LLM_TIMEOUT`) across `internal/aiops/adapters/llm/synthesizer.go`, `cmd/aiops/main.go`, `render.yaml`, and `.env.aiven.example`.

### Extra Tests Executed With `GEMINI_API_KEY`
1. **Live Cluster Q&A (`POST /api/ops/ask`)**:
   - Query: `"why did checkout errors spike in the last 15 minutes?"`
   - Gemini synthesized a telemetry-grounded response confirming `Error Count: 0`, `Error Rate (RPS): 0`, and noted Prometheus connection refusal (`localhost:9090` not running).
2. **Live Incident Root-Cause Synthesis (`AIOPS_FALLBACK_LOG_FILE` JSONL)**:
   - Tested `aiops.exe` with structured cross-service `ERROR` logs (`INVENTORY_DB_TIMEOUT`, `PAYMENT_WEBHOOK_TIMEOUT`, `INVENTORY_CIRCUIT_OPEN`) sharing `corr-inc-42` and `corr-inc-99`.
   - Gemini accurately cited `error_count: 3`, `PAYMENT_WEBHOOK_TIMEOUT` (`2` occurrences, `corr-inc-42` linked to `INVENTORY_DB_TIMEOUT` in `inventory`), and `INVENTORY_CIRCUIT_OPEN` (`1` occurrence, `corr-inc-99`).
3. **MCP HTTP (`POST /mcp/sse`) & `stdio` (`aiops.exe --transport=stdio`)**:
   - `GET /mcp/sse` returned `200 OK` (`Content-Type: text/event-stream`, `event: endpoint`).
   - `tools/list` returned `query_error_spikes`, `trace_correlation_id`, `get_system_health`.
   - `tools/call` verified `get_system_health` (`overall_status: "healthy"`, all 6 services `up`), `query_error_spikes`, and `trace_correlation_id` (reconstructed cross-service timeline for `corr-inc-42`).

---

## 3. All Bugs Found & Fixed During Local Verification

1. **Aiven `pool_max_conns=4` rejected by `pgx.Connect` (`cmd/migrate/main.go`)**: Parsed DSNs via `pgxpool.ParseConfig` (which strips `pool_*` runtime parameters) before `pgx.ConnectConfig`, and aggregated candidate DB errors via `errors.Join`.
2. **Windows port conflicts (`pgweb.exe` on `:8081`, `httpd` on `:8080`)**: Updated `cmd/allinone/main.go` (`allocPort` assigns free loopback ports starting at `18081–18085`) and `scripts/dev_local.ps1` (switches Gateway to a free port such as `8090` when `8080` is occupied).
3. **Slow 10k-event seed projection over remote Aiven WAN**: Added `pgx.Batch` projection (`ApplyInventoryEventsBatch` in `internal/catalog/adapters/postgres/repo.go`), Redis pipeline batching (`InvalidateAndUpsertBatch` in `internal/catalog/adapters/redis/cache.go`), `HandleBatch` in `internal/catalog/application/projector.go` + `internal/catalog/adapters/kafka/consumer.go`, and `BatchSize: 400` / `NumWorkers: 32` outbox concurrency in `cmd/inventory/main.go`.
4. **Gateway WAN timeouts (`504` on `/api/eval/setup`)**: Made proxy/client timeouts configurable (`INVENTORY_TIMEOUT=5s`, `CHECKOUT_TIMEOUT=8s`, `CATALOG_TIMEOUT=3s`, `EVAL_SYNC_TIMEOUT=6s`) in `cmd/gateway/main.go` and `cmd/checkout/main.go`, and raised Redis cache timeouts to `500ms` in `internal/catalog/application/reader.go`.
5. **MCP SSE `500 streaming unsupported` & Gateway `/mcp/` routing**: Added `Flush()` to `statusWriter` in `pkg/metrics/metrics.go`, `/mcp/` proxy route in `internal/gateway/adapters/http/handler.go`, and `FlushInterval = -1` in `cmd/gateway/main.go`.
6. **Git Bash `UID` readonly error & check #9 webhook race**: Renamed `UID` -> `USER_ID` in `scripts/verify_eval_contract.sh` and set default `MOCK_PAYMENT_MIN_DELAY_MS=1200` / `MOCK_PAYMENT_MAX_DELAY_MS=1800` in `scripts/dev_local.ps1`, `.env.aiven.example`, and `render.yaml`.

---

## 4. Complete API Endpoint Verification Matrix

| Endpoint | Scenario Tested | Observed HTTP | Verification Summary |
| :--- | :--- | :--- | :--- |
| `GET /` | Live Ops Console HTML | `200 OK` | Serves HTML UI with 6-service health grid & AI Ops Copilot form |
| `GET /docs` | Swagger UI | `200 OK` | Loads `/openapi.yaml` |
| `GET /openapi.yaml` | OpenAPI 3.1.0 Spec | `200 OK` | Valid YAML spec |
| `GET /healthz` | Liveness probe | `200 OK` | `{"status":"ok"}` |
| `GET /readyz` | Readiness probe | `200 OK` | `{"status":"ready"}` |
| `GET /metrics` | Prometheus metrics | `200 OK` | Exposes `gateway_bulkhead_rejected_total`, `http_requests_total`, etc. |
| `GET /grafana` | `GRAFANA_URL=disabled` | `503` | Graceful `grafana service unavailable` |
| `GET /api/ops/health` | 6-service aggregated health | `200 OK` | All 6 (`aiops`, `catalog`, `checkout`, `gateway`, `inventory`, `notifier`) `"up"` (`0–1ms`) |
| `POST /api/ops/ask` | Valid question (live Gemini) | `200 OK` | Grounded Gemini answer + `metrics_snapshot`, `top_errors`, `tools_used`, `correlation_id` |
| `POST /api/ops/ask` | Empty question | `400 Bad Request` | Rejects blank `question` |
| `GET /mcp/sse` | MCP SSE stream via Gateway | `200 OK` | `Content-Type: text/event-stream`, emits `event: endpoint` + `sessionId` |
| `POST /mcp/sse` | `tools/list`, `get_system_health`, `query_error_spikes` | `200 OK` | JSON-RPC 2.0 responses |
| `POST /api/eval/setup` | Seed store + issue JWTs | `200 OK` | Syncs Catalog & returns Bearer tokens |
| `GET /api/eval/stats` | Aggregated store/order stats | `200 OK` | Returns `available_stock`, `confirmed_orders`, `catalog_available_qty` |
| `GET /api/stores/{id}/products` | Seeded store (`store-1`) & missing store | `200` / `404` | Returns `products[]` when present, `404` when absent |
| `GET /api/analytics/restock-suggestions` | Velocity & stockout ETA | `200 OK` | Returns `generated_at` and `suggestions[]` |
| `POST /api/cart/reserve` | No JWT / excess qty / valid qty | `401` / `409` / `200` | Enforces auth, atomic stock guard (`0` oversell across 50 parallel users) |
| `POST /api/cart/reserve` | 25 parallel requests (1 user, burst=15) | `200` (15x) / `429` (10x) | `429` includes `Retry-After: 1` |
| `POST /api/cart/reserve/smart` | Nearest-store Haversine fallback | `200 OK` | `fallback_used: true`, returns `fulfilled_store_id` & `reservation_id` |
| `POST /api/cart/release` | Release active + repeat release | `200 OK` | Idempotent `{"status":"RELEASED"}` |
| `POST /api/checkout` | Missing `Idempotency-Key` / valid / duplicate | `400` / `200` / `200` | Same `Idempotency-Key` returns identical order ID |
| `GET /api/orders/{id}` | Owner after auto-webhook / non-owner / missing | `200` (`CONFIRMED`) / `403` / `404` | Auto-confirmed via MockProvider; `notifier` dispatches `OrderConfirmed` |
| `POST /api/payments/webhook` | Signed `succeeded` / `failed` / tampered sig | `200` / `200` / `401` | HMAC-SHA256 verification + saga confirmation/compensation |

---

## 5. Step-by-Step Guide to Reproduce Everything Locally (Windows)

### Step 1 — Start the Full Stack (Connected to `.env` Aiven + Gemini)
In **Terminal 1** (PowerShell at repo root):
```powershell
.\scripts\dev_local.ps1
```
- Note the Gateway URL printed on startup (e.g., `http://localhost:8080`, or `http://localhost:8090` if another app like `httpd` is using `8080`).
- Open `http://localhost:8090/` in your browser to see all 6 green service badges and the AI Ops Copilot UI.

### Step 2 — Run the 11-Point Contract Verifier
In **Terminal 2** (replace `8090` with the port printed in Terminal 1):
```powershell
$env:SKIP_GRAFANA_CHECK = "true"
& "C:\Program Files\Git\bin\bash.exe" ./scripts/verify_eval_contract.sh http://localhost:8090
```

### Step 3 — Test Live Gemini AI Ops & MCP Endpoints
In **Terminal 2**:
```powershell
$base = "http://localhost:8090"

# 1. Live Gemini AI Ops Q&A
Invoke-RestMethod -Method Post -Uri "$base/api/ops/ask" `
  -ContentType "application/json" `
  -Body '{"question":"why did checkout errors spike in the last 15 minutes?"}' | ConvertTo-Json -Depth 6

# 2. MCP tools/list
Invoke-RestMethod -Method Post -Uri "$base/mcp/sse" `
  -ContentType "application/json" `
  -Body '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' | ConvertTo-Json -Depth 6

# 3. MCP get_system_health
Invoke-RestMethod -Method Post -Uri "$base/mcp/sse" `
  -ContentType "application/json" `
  -Body '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_system_health","arguments":{}}}' | ConvertTo-Json -Depth 6

# 4. MCP query_error_spikes
$now = (Get-Date).ToUniversalTime()
$mcpBody = @{
  jsonrpc = "2.0"; id = 3; method = "tools/call"
  params = @{ name = "query_error_spikes"; arguments = @{ start_time = $now.AddMinutes(-15).ToString("o"); end_time = $now.ToString("o"); service = "checkout" } }
} | ConvertTo-Json -Depth 5
Invoke-RestMethod -Method Post -Uri "$base/mcp/sse" -ContentType "application/json" -Body $mcpBody | ConvertTo-Json -Depth 6

# 5. MCP SSE stream check (closes after 2s)
curl.exe -sS -N -D - --max-time 2 "$base/mcp/sse"
```

### Step 4 — Test Live Gemini Incident Diagnosis Over Structured JSONL Logs (`AIOPS_FALLBACK_LOG_FILE`) + MCP `stdio`
*(Writes a UTF-8 JSONL file **without BOM** using `[System.IO.File]::WriteAllLines` so line 1 parses cleanly in PowerShell 5.1.)*
```powershell
# Load .env into current session
Get-Content .env | ForEach-Object {
  $l = $_.Trim(); if ($l -and -not $l.StartsWith("#") -and $l.Contains("=")) {
    $i = $l.IndexOf("="); $k = $l.Substring(0,$i).Trim(); $v = $l.Substring($i+1).Trim()
    if (($v.StartsWith('"') -and $v.EndsWith('"')) -or ($v.StartsWith("'") -and $v.EndsWith("'"))) { $v = $v.Substring(1,$v.Length-2) }
    [Environment]::SetEnvironmentVariable($k, $v, "Process")
  }
}

$now = (Get-Date).ToUniversalTime()
$logFile = Join-Path $env:TEMP "blinkut-incident-repro.jsonl"
$lines = @(
  "{`"time`":`"$($now.AddMinutes(-3).ToString('o'))`",`"level`":`"INFO`",`"service`":`"gateway`",`"correlation_id`":`"corr-inc-42`",`"msg`":`"proxying checkout request`"}"
  "{`"time`":`"$($now.AddMinutes(-2).ToString('o'))`",`"level`":`"ERROR`",`"service`":`"inventory`",`"correlation_id`":`"corr-inc-42`",`"error_code`":`"INVENTORY_DB_TIMEOUT`",`"msg`":`"inventory reserve timed out`"}"
  "{`"time`":`"$($now.AddMinutes(-2).ToString('o'))`",`"level`":`"ERROR`",`"service`":`"checkout`",`"correlation_id`":`"corr-inc-42`",`"error_code`":`"PAYMENT_WEBHOOK_TIMEOUT`",`"msg`":`"payment webhook timed out`"}"
  "{`"time`":`"$($now.AddMinutes(-1).ToString('o'))`",`"level`":`"ERROR`",`"service`":`"checkout`",`"correlation_id`":`"corr-inc-99`",`"error_code`":`"INVENTORY_CIRCUIT_OPEN`",`"msg`":`"inventory circuit breaker open`"}"
)
[System.IO.File]::WriteAllLines($logFile, $lines, (New-Object System.Text.UTF8Encoding($false)))

$env:AIOPS_FALLBACK_LOG_FILE = $logFile
$env:PORT = "18095"

# MCP stdio mode
@(
  '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
  '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"trace_correlation_id","arguments":{"correlation_id":"corr-inc-42"}}}'
) -join "`n" | .\bin\aiops.exe --transport=stdio 2>$null

# Live Gemini HTTP incident analysis
$p = Start-Process -FilePath ".\bin\aiops.exe" -PassThru -WindowStyle Hidden
Start-Sleep -Seconds 2
try {
  Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:18095/api/ops/ask" `
    -ContentType "application/json" `
    -Body '{"question":"why did checkout errors spike in the last 10 minutes?"}' | ConvertTo-Json -Depth 6
} finally {
  Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
  Remove-Item $logFile -ErrorAction SilentlyContinue
}
```

### Step 5 — Run Go Unit Tests, Postgres Integration Tests, and CLI Tools
```powershell
# 1. All Go unit tests + vet (no DB side effects)
go test -count=1 ./...
go vet ./...

# 2. Live Aiven PostgreSQL integration tests (stop dev_local.ps1 first; -p 1 stays under 20-conn limit)
Get-Content .env | ForEach-Object {
  $l = $_.Trim(); if ($l -and -not $l.StartsWith("#") -and $l.Contains("=")) {
    $i = $l.IndexOf("="); [Environment]::SetEnvironmentVariable($l.Substring(0,$i).Trim(), $l.Substring($i+1).Trim(), "Process")
  }
}
go test -p 1 -count=1 -v ./internal/inventory/adapters/postgres ./internal/checkout/adapters/postgres ./internal/catalog/adapters/postgres

# 3. Restore seed data after repo_test.go truncates tables, and verify DLQ replay CLI
.\bin\migrate.exe
.\bin\seed.exe
.\bin\replay.exe --mode=replay-dlq --dry-run
```
