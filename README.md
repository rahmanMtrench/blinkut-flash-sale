# Blinkut Flash Sale — Distributed High-Concurrency Backend

A production-grade, hex-architected Go (`1.26`) flash-sale commerce platform across **500 dark stores** and **20 flash-sale products (50,000 units)** engineered for **zero oversell**, **CQRS read scalability**, **spike protection**, **durable transactional outbox + saga compensation**, **Gemini-powered AI Ops diagnostics**, and **one-command local/Render deployment**.

---

## Documentation, Architecture & Verification Reports

| Document / Asset | Description |
| :--- | :--- |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Deep-dive on hybrid strong/eventual consistency, 4 solved concurrency races, Redpanda partitioning by `product_id`, and 10x scaling plan (30k RPS) |
| [docs/TEST_AND_API_REPORT.md](docs/TEST_AND_API_REPORT.md) | **Complete Test, Gemini AI Ops & API Verification Report** + step-by-step Windows reproduction guide (all unit, Postgres `-p 1`, contract, Gemini, MCP, and CLI tests) |
| [api/openapi.yaml](api/openapi.yaml) | OpenAPI 3.1.0 specification (served interactively at `GET /docs` and `GET /openapi.yaml`) |
| [render.yaml](render.yaml) | Render Blueprint for zero-cold-start single-container deployment (`cmd/allinone`) with auto-migrate & auto-seed |
| [.env.example](.env.example) & [.env.aiven.example](.env.aiven.example) | Root environment template (local Docker & Aiven Free Tier) + `GEMINI_API_KEY` |
| [docs/RENDER_API_REPORT.md](docs/RENDER_API_REPORT.md) | Live Render deployment verification report (`29/29` endpoints + `11/11` contract checks) |
| [scripts/dev_local.ps1](scripts/dev_local.ps1) | Windows PowerShell all-in-one builder & launcher (auto-loads `.env`, resolves port conflicts, runs `migrate` + `seed`) |
| [scripts/verify_eval_contract.sh](scripts/verify_eval_contract.sh) | 11-point automated end-to-end contract verifier |
| [loadtest/flash_sale.js](loadtest/flash_sale.js) & [loadtest/run.sh](loadtest/run.sh) | Parameterized `k6` flash-sale load test (`--profile=small` and `--profile=full`) |
| [chaos/kill_consumer_test.sh](chaos/kill_consumer_test.sh) | Mid-flow Docker consumer kill chaos test (G1 durability proof) |
| [deploy/docker/docker-compose.prod.yml](deploy/docker/docker-compose.prod.yml) & [deploy/helm/blinkut](deploy/helm/blinkut) | Hardened production VPS Docker Compose + Caddy TLS stack and Kubernetes Helm v3 chart |

---

## System Architecture

```mermaid
flowchart LR
    Client["Shoppers / k6 / Evaluator"] --> Edge["Caddy HTTPS (:443) or Gateway (:8080)"]
    Edge -->|"All App & API Routes"| GW["Gateway - JWT, Redis Lua RL, Waiting Room, Circuit Breakers"]
    Edge -->|"/grafana/..."| Graf["Grafana (:3000) - RED and Ops Dashboard"]
    Edge -->|"/mcp/ and /api/ops/"| AIOps["AI Ops Copilot - Gemini + MCP SSE/stdio + /api/ops/ask"]

    GW -->|"/api/cart/reserve and smart"| Inv["Inventory - ACID Stock, TTL Reaper, Nearest-Store"]
    GW -->|"/api/checkout, orders, webhook"| Chk["Checkout - Idempotency, Saga, Compensator"]
    GW -->|"/api/stores, /api/analytics"| Cat["Catalog CQRS - singleflight, Redis/Valkey, Batch Sync, Velocity"]

    Inv -->|"Outbox Relay"| Kafka["Redpanda / Aiven Kafka - inventory.events, checkout.events, blinkut.dlq"]
    Chk -->|"Outbox Relay"| Kafka
    Kafka --> Cat
    Kafka --> Notif["Notifier - 16-Worker Pool and DLQ"]
    Kafka -.->|"Offset-0 Replay and DLQ"| Replay["Replay CLI (cmd/replay)"]

    AIOps --> Prom["Prometheus (:9090)"]
    AIOps --> Loki["Loki (:3100) / JSONL Fallback"]
```

### Microservices & CLI Entrypoints (`cmd/`)

| Binary | Default Port | Responsibility |
| :--- | :--- | :--- |
| `cmd/gateway` | `8080` | Edge router, Live Ops Console (`/`), Swagger UI (`/docs`), JWT verification, Redis/in-memory sliding-window rate limiter, per-SKU Waiting Room, bulkheads, circuit breakers, `/api/ops/*` + `/mcp/*` proxy |
| `cmd/inventory` | `8081` | Linearizable stock decrement (`available_stock >= qty`), `TTLReaper` (`FOR UPDATE SKIP LOCKED`), Haversine nearest-store fallback, transactional outbox relay |
| `cmd/checkout` | `8082` | `Idempotency-Key` guard, checkout saga, `MockProvider` 16-worker HMAC-SHA256 webhook dispatcher, stuck-saga `TimeoutCompensator`, outbox relay |
| `cmd/catalog` | `8083` | CQRS read projection (`pgx.Batch` batch sync + single-event idempotency), Redis/Valkey cache + `singleflight` stampede protection, 5-minute rolling velocity restock tracker |
| `cmd/notifier` | `8084` | Consumes `checkout.events` with a 16-worker pool, Redis/Valkey `SET NX EX` deduplication, 3x retry backoff, and `blinkut.dlq` routing |
| `cmd/aiops` | `8085` | Root-cause incident analyzer (`POST /api/ops/ask`) and MCP server (`GET/POST /mcp/sse`, `--transport=stdio`) using Prometheus + Loki/JSONL + Gemini (`gemini-3.5-flash-lite`) with deterministic fallback |
| `cmd/allinone` | `8080` | Launches all 6 microservices in one container/process tree on dynamic internal loopback ports (ideal for Render Free Tier and Windows dev) |
| `cmd/migrate` | CLI | Pure-Go embedded SQL migrator; auto-creates `inventory_db`, `checkout_db`, and `catalog_db` and ensures all 4 Kafka topics exist |
| `cmd/seed` | CLI | Idempotently seeds 500 dark stores across 8 Indian metro clusters and 20 flash-sale products (50,000 total units) |
| `cmd/replay` | CLI | Deterministic `--mode=rebuild-catalog` (offset-0 replay) and `--mode=replay-dlq` (`--dry-run` / `--event-type` / `--limit`) |

---

## Live Endpoints & Consoles

| Endpoint | Auth | Purpose |
| :--- | :--- | :--- |
| `GET /` | Public | Live Ops Console (6-service health badges, quick links, interactive AI Ops Copilot) |
| `GET /docs` & `GET /openapi.yaml` | Public | Interactive OpenAPI 3.1.0 Swagger UI & raw YAML spec |
| `GET /healthz` & `GET /readyz` & `GET /metrics` | Public | Liveness, readiness, and Prometheus RED metrics |
| `GET /grafana` | Public | Provisioned Grafana Ops Dashboard (when Grafana is enabled) |
| `POST /api/ops/ask` | Public | AI Ops Copilot root-cause Q&A backed by Prometheus + Loki/JSONL + Gemini (`gemini-3.5-flash-lite`) |
| `GET /mcp/sse` & `POST /mcp/sse` | Public | Model Context Protocol (MCP) SSE & JSON-RPC endpoint (`query_error_spikes`, `trace_correlation_id`, `get_system_health`) |
| `POST /api/eval/setup` & `GET /api/eval/stats` | Public (gated by `ENABLE_EVAL_HOOKS=true`) | Deterministic stock reset + JWT issuance + cross-service reconciliation stats |
| `GET /api/stores/{storeId}/products` | Public | CQRS catalog read endpoint (`singleflight` + Redis/Valkey cache) |
| `GET /api/analytics/restock-suggestions` | Public | Real-time 5-minute rolling sales velocity, stockout ETA, and restock recommendations |
| `POST /api/cart/reserve` & `POST /api/cart/reserve/smart` | Bearer JWT | Atomic stock hold & nearest-store Haversine fallback |
| `POST /api/cart/release` | Bearer JWT | Idempotent reservation release & stock restoration |
| `POST /api/checkout` | Bearer JWT + `Idempotency-Key` | Idempotent checkout saga initiation |
| `GET /api/orders/{id}` | Bearer JWT (owner) | Order status & details (`PAYMENT_PENDING`, `CONFIRMED`, `CANCELLED`) |
| `POST /api/payments/webhook` | `X-Signature` (HMAC-SHA256) | Signed payment callback (`succeeded` / `failed`) |

---

## Quickstart & Deployment Options

### Option 1: Windows Local Run With Free Cloud Infra (Aiven + No Docker)

1. Provision 3 free-tier services on **Aiven**: **PostgreSQL**, **Apache Kafka** (TLS + SASL `SCRAM-SHA-256` or mTLS), and **Valkey**.
2. Copy the template and fill in your credentials (plus optional `GEMINI_API_KEY` for AI Ops):
   ```powershell
   Copy-Item .env.aiven.example .env
   ```
3. Build, auto-migrate (`inventory_db`, `checkout_db`, `catalog_db` + 4 Kafka topics), seed 50,000 units, and launch all 6 services:
   ```powershell
   .\scripts\dev_local.ps1
   ```
   *(If port `8080` is occupied on Windows, `dev_local.ps1` automatically switches Gateway to `8090` and prints the exact URL.)*

### Option 2: Full Local Stack via Docker Compose

```bash
# 1. Start PostgreSQL, Redpanda, Redis, Prometheus, Loki, Promtail, Grafana
make up

# 2. Apply migrations, create Kafka topics, and seed 500 stores / 50,000 units
go run ./cmd/migrate
make seed

# 3. Start microservices (either individually via `go run ./cmd/...`, `go run ./cmd/allinone`, or Docker profile)
docker compose --profile services up -d --build
```

### Option 3: Free Cloud Deployment on Render (`render.yaml`) + Aiven

1. Push this repository to GitHub/GitLab (`.env` and `certs/` are excluded by `.gitignore`).
2. In **Render Dashboard** → **New +** → **Blueprint** → select your repository ([render.yaml](render.yaml)).
3. Paste your Aiven connection strings (`INVENTORY_DB_URL`, `CHECKOUT_DB_URL`, `CATALOG_DB_URL` with `?sslmode=require&pool_max_conns=4`, `REDIS_URL`, `KAFKA_BROKERS`, `KAFKA_CA_CERT`, `KAFKA_USERNAME`/`KAFKA_PASSWORD`, and optional `GEMINI_API_KEY`).
4. Click **Apply**. Render builds [Dockerfile](Dockerfile), launches `/usr/local/bin/allinone` inside 1 Free Web Service (`750 hrs/month`), runs `migrate` + `seed` on boot, and exposes `/healthz` and the full API over HTTPS.

### Option 4: Hardened Production VPS / Kubernetes

```bash
# Production VPS (Docker Compose + Caddy automatic HTTPS)
cp deploy/docker/.env.prod.example deploy/docker/.env.prod
docker compose -f deploy/docker/docker-compose.prod.yml --env-file deploy/docker/.env.prod up -d --build

# Validate Kubernetes Helm v3 chart (6 Deployments, Services, HPAs, Ingress)
helm lint deploy/helm/blinkut
helm template blinkut deploy/helm/blinkut
```

---

## Automated Verification, Load/Chaos Tests & Reproducible Guide

For full observed test results and step-by-step copy-paste reproduction commands (including Windows PowerShell & Git Bash instructions), see **[docs/TEST_AND_API_REPORT.md](docs/TEST_AND_API_REPORT.md)**.

```bash
# 1. Go unit tests & static analysis (all 37 testable packages)
go test -count=1 ./...
go vet ./...

# 2. Live PostgreSQL integration tests (-p 1 stays within Aiven Free Tier's 20-connection cap)
go test -p 1 -count=1 -v ./internal/inventory/adapters/postgres ./internal/checkout/adapters/postgres ./internal/catalog/adapters/postgres

# 3. 11-point automated contract verifier (set SKIP_GRAFANA_CHECK=true when Grafana is disabled)
SKIP_GRAFANA_CHECK=true ./scripts/verify_eval_contract.sh http://localhost:8080

# 4. k6 Flash-Sale Load Test (small: 50 stock / 25 VUs; full: 500 stock / 150 VUs)
./loadtest/run.sh --profile=small
./loadtest/run.sh --profile=full

# 5. Mid-Flow Docker Chaos Test (G1 durability proof)
./chaos/kill_consumer_test.sh

# 6. AI Ops Copilot (HTTP + MCP stdio)
curl -s -X POST http://localhost:8080/api/ops/ask \
  -H "Content-Type: application/json" \
  -d '{"question":"why did checkout errors spike in the last 15 minutes?"}'
go run ./cmd/aiops --transport=stdio
```

---

## Test Logins & Evaluation Tokens

Blinkut does not use static hardcoded passwords; user JWTs are issued dynamically by `POST /api/eval/setup` (enabled when `ENABLE_EVAL_HOOKS=true`):

```bash
curl -s -X POST https://blinkut-flash-sale-9opw.onrender.com/api/eval/setup \
  -H "Content-Type: application/json" \
  -d '{"store_id":"store-1","product_id":"prod-1","stock":10,"users":5}'
```

This seeds stock, syncs Catalog, and returns `{"users": [{"id": "eval-user-1", "token": "<JWT>"}, ...]}`. Pass `Authorization: Bearer <token>` on protected endpoints (`/api/cart/reserve`, `/api/cart/reserve/smart`, `/api/cart/release`, `/api/checkout`, `/api/orders/:id`).

---

## Feature Status

| Requirement | Status | Implementation & Verification |
| :--- | :---: | :--- |
| **M1 — Services & Contracts** | Done | OpenAPI 3.1 (`api/openapi.yaml`), 11 event schemas (`api/events/`), JWT + `X-Internal-Auth` |
| **M2 — Inventory & Zero Oversell** | Done | `UPDATE ... WHERE available_stock >= qty`, `TTLReaper`, `TestRepository_ZeroOversell` (300 goroutines), 50-way parallel contract check |
| **M3 — Checkout Saga & Idempotency** | Done | `Idempotency-Key` guard, `MockProvider` signed webhooks (`whsec_aiopen_r2_test`), compensation & `TimeoutCompensator` |
| **M4 — Event-Driven Sync & Replay** | Done | Transactional `outbox_events`, `product_id` partitioning, batch/idempotent Catalog projector, `cmd/replay` |
| **M5 — Spike Protection** | Done | Redis Lua + in-memory rate limiter (`429` + `Retry-After`), per-SKU Waiting Room, bulkheads, circuit breakers, `singleflight` |
| **M6 — Load Test (`k6`)** | Done | `loadtest/flash_sale.js` & `loadtest/run.sh`; executed `--profile=small` on Render (`50/50` orders, `0` oversell in [loadtest/RESULTS.md](loadtest/RESULTS.md)) |
| **M7 — Observability & AI Ops / MCP** | Done | `slog` JSON w/ `X-Correlation-ID`, RED `/metrics`, Grafana dashboard JSON, `POST /api/ops/ask` (Gemini `gemini-3.5-flash-lite` + fallback), MCP SSE & `stdio` |
| **G1 — Chaos Test** | Script Ready | `chaos/kill_consumer_test.sh` implemented; not executed on local Windows host (no Docker Desktop) |
| **G2 — DLQ + Replay CLI** | Done | `blinkut.dlq` + `cmd/replay --mode=replay-dlq` (verified `--dry-run` against Aiven Kafka) |
| **Bonus — Nearest-Store Fallback** | Done | `POST /api/cart/reserve/smart` (Haversine across 500 stores), verified in contract & API sweeps |
| **Bonus — Restock Suggestions** | Done | `GET /api/analytics/restock-suggestions` (5-min rolling velocity), verified live |
| **Bonus — Kubernetes / Helm** | Done | `deploy/helm/blinkut/` Helm v3 chart (6 Deployments, Services, HPAs, Ingress) |

---

## AI Usage Log

| Phase | How AI Was Used | Verification Performed |
| :--- | :--- | :--- |
| **Architecture & Scaffolding** | Assisted with hexagonal package structure (`domain`, `ports`, `application`, `adapters`), OpenAPI 3.1 spec, and JSON event schemas | Reviewed all generated contracts and verified with `go vet ./...` |
| **Concurrency, Saga & Outbox** | Assisted with `FOR UPDATE SKIP LOCKED` TTL reaper, `IdempotencyGuard`, transactional outbox relay, and `singleflight` reader | Verified with `go test -count=1 ./...` and sequential live Postgres stress tests (`TestRepository_ZeroOversell`, `TestRepository_50GoroutineIdempotencyAndOutbox`) |
| **Cloud / Render & AI Ops** | Assisted with `pkg/kafka` TLS/SASL/mTLS, `pkg/redisx` `REDIS_URL`, `cmd/migrate`, `cmd/allinone`, batched Catalog projection, and `gemini-3.5-flash-lite` model update | Verified live on `https://blinkut-flash-sale-9opw.onrender.com` via `verify_eval_contract.sh` (11/11), 29-endpoint sweep, and `k6` (`oversell_count=0`) |

