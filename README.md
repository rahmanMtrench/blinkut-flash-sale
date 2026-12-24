# Blinkut Flash Sale — Distributed High-Concurrency Backend

A production-grade, hex-architected Go (`1.26`) flash-sale commerce platform across **500 dark stores** and **20 flash-sale products (50,000 units)** engineered for **zero oversell**, **CQRS read scalability**, **spike protection**, **durable outbox + saga compensation**, and **AI-assisted observability**.

> Deep-dive design, consistency guarantees, race solutions, and 10x scaling roadmap: see [ARCHITECTURE.md](ARCHITECTURE.md).

---

## System Architecture

```mermaid
flowchart LR
    Client["Shoppers / k6 / Evaluator"] --> Caddy["Caddy HTTPS (:443)"]
    Caddy -->|"All App & API Routes"| GW["Gateway (:8080) - JWT, Redis Lua RL, Waiting Room, Circuit Breakers"]
    Caddy -->|"/grafana/..."| Graf["Grafana (:3000) - RED and Ops Dashboard"]
    Caddy -->|"/mcp/ and /api/ops/"| AIOps["AI Ops Copilot (:8085) - MCP stdio/SSE and /api/ops/ask"]

    GW -->|"/api/cart/reserve and smart"| Inv["Inventory (:8081) - ACID Stock, TTL Reaper, Nearest-Store"]
    GW -->|"/api/checkout, orders, webhook"| Chk["Checkout (:8082) - Idempotency, Saga, Compensator"]
    GW -->|"/api/stores, /api/analytics"| Cat["Catalog CQRS (:8083) - singleflight, Redis, Velocity"]

    Inv -->|"Outbox Relay"| RP["Redpanda (Kafka) - inventory.events, checkout.events, blinkut.dlq"]
    Chk -->|"Outbox Relay"| RP
    RP --> Cat
    RP --> Notif["Notifier (:8084) - 16-Worker Pool and DLQ"]
    RP -.->|"Offset-0 Replay and DLQ"| Replay["Replay CLI (cmd/replay)"]

    AIOps --> Prom["Prometheus (:9090)"]
    AIOps --> Loki["Loki (:3100)"]
```

<details>
<summary>ASCII Architecture Diagram (for plain-text viewers without Mermaid)</summary>

```text
Shoppers / k6 / Evaluator
   │
   ▼
Caddy HTTPS (:443)
   ├── /grafana/*        ──▶ Grafana (:3000) ◀── Prometheus (:9090) & Loki (:3100)
   ├── /mcp/*, /api/ops/*──▶ AI Ops Copilot (:8085) [MCP stdio/SSE & POST /api/ops/ask]
   └── /*                ──▶ Gateway (:8080) [JWT, Redis Lua RL, Waiting Room, Breakers]
                               ├── /api/cart/reserve*  ──▶ Inventory (:8081) [ACID + TTL + Nearest-Store]
                               ├── /api/checkout*      ──▶ Checkout (:8082)  [Idempotency + Saga + Webhook]
                               └── /api/stores*, /api/analytics* ──▶ Catalog (:8083) [CQRS + singleflight + Velocity]
                                                                       ▲
                                     Inventory/Checkout Outbox ──▶ Redpanda ──▶ Notifier (:8084) & Replay CLI
```

</details>

---

## Live Endpoints & Consoles

| Endpoint | Purpose |
| :--- | :--- |
| `GET /` | Live Ops Landing Page (6-service health badges, quick links, interactive AI Ops Copilot) |
| `GET /docs` | Interactive OpenAPI 3.1 Swagger UI (`/openapi.yaml`) |
| `GET /grafana` | Provisioned Grafana Ops Dashboard (`deploy/docker/grafana/dashboards/blinkut-ops.json`) |
| `POST /api/ops/ask` | AI Ops Copilot root-cause Q&A backed by Prometheus + Loki + JSONL fallback |
| `GET /mcp/sse` | Model Context Protocol (MCP) SSE server (`query_error_spikes`, `trace_correlation_id`, `get_system_health`) |
| `POST /api/cart/reserve/smart` | Nearest-store Haversine fallback reservation |
| `GET /api/analytics/restock-suggestions` | Real-time 5-minute rolling velocity stockout ETA & restock recommendations |

---

## Quickstart

### Local Infrastructure + Services
```bash
# 1. Start PostgreSQL, Redpanda, Redis, Prometheus, Loki, Promtail, Grafana
make up

# 2. Apply migrations & bootstrap seed (500 stores, 20 products, 50,000 units)
# (Run migrations in migrations/{inventory,checkout,catalog}/001_init.sql, then:)
make seed

# 3. Start microservices in separate terminals (or via Docker Compose services profile)
go run ./cmd/inventory
go run ./cmd/checkout
go run ./cmd/catalog
go run ./cmd/notifier
go run ./cmd/aiops
ENABLE_EVAL_HOOKS=true go run ./cmd/gateway
```

### Hardened Production VPS Deployment (4GB–8GB RAM)
```bash
cp deploy/docker/.env.prod.example deploy/docker/.env.prod
# Edit DOMAIN, JWT_SECRET, INTERNAL_AUTH_SECRET as needed (PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test)
docker compose -f deploy/docker/docker-compose.prod.yml --env-file deploy/docker/.env.prod up -d --build
```

---

## Automated Verification & Load/Chaos Testing

### 1. Automated Eval Contract Verifier (11 End-to-End Checks)
```bash
./scripts/verify_eval_contract.sh http://localhost:8080
# Or against live HTTPS domain:
./scripts/verify_eval_contract.sh https://your-domain.example.com
```

### 2. Parameterized k6 Load Tests
```bash
# Full profile (STOCK=500, USERS=1000, VUS=150, DURATION=45s)
./loadtest/run.sh --profile=full

# Small quick-check profile (STOCK=50, USERS=100, VUS=25, DURATION=15s)
./loadtest/run.sh --profile=small
```
Target thresholds enforced by [loadtest/flash_sale.js](loadtest/flash_sale.js) and recorded to `loadtest/RESULTS.md`:

| Profile | Stock | Users | VUs | Duration | Catalog p95 | 5xx Errors | Oversell Count |
| :--- | ---: | ---: | ---: | :--- | :--- | ---: | ---: |
| `full` | 500 | 1000 | 150 | 45s | `< 100 ms` | `0` | `0` |
| `small` | 50 | 100 | 25 | 15s | `< 100 ms` | `0` | `0` |

### 3. Mid-Flow Chaos Test (G1 Durability Proof)
```bash
./chaos/kill_consumer_test.sh
```
Seeds `stock = 100`, fires 60 concurrent reserve+checkout flows, kills `blinkut-catalog` and `blinkut-notifier` 1s into the burst, verifies `0` checkout/inventory errors, restarts both containers, waits 5s for Redpanda rebalance + catch-up, asserts `Catalog available_qty == Inventory DB available_stock == 40` with `0` unpublished outbox rows, and writes `chaos/CHAOS_REPORT.md`.

### 4. AI Ops Copilot & MCP Demo
```bash
# Live HTTP Copilot
curl -s -X POST http://localhost:8080/api/ops/ask \
  -H "Content-Type: application/json" \
  -d '{"question":"why did checkout errors spike at 20:03?"}' | jq .

# MCP stdio mode (for Claude Desktop / Cursor)
go run ./cmd/aiops --transport=stdio
```

### 5. Go Test Suite & Helm v3 Kubernetes Chart
```bash
go test -race ./...
go vet ./...

# Validate / render production Kubernetes Helm v3 manifests (6 Deployments, Services, HPAs, Ingress)
helm lint deploy/helm/blinkut
helm template blinkut deploy/helm/blinkut
```
