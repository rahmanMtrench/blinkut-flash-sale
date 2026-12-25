# Blinkut Flash Sale — Deep-Dive Architecture Guide

This document explains the system architecture diagram, data model, distributed systems guarantees, concurrency mechanisms, architectural trade-offs, and 10x scaling roadmap implemented across the Blinkut Flash Sale backend.

---

## 0. Architecture Diagram

```mermaid
flowchart LR
    Client["Shoppers / k6 / Evaluator"] --> Edge["Caddy HTTPS (:443) or Gateway (:8080)"]
    Edge -->|"/* (JWT, Redis Lua RL, Waiting Room, Breakers)"| GW["Gateway"]
    Edge -->|"/grafana/*"| Graf["Grafana Dashboard"]
    Edge -->|"/mcp/* and /api/ops/*"| AIOps["AI Ops Copilot (Gemini + MCP)"]

    GW -->|"/api/cart/reserve, smart, release"| Inv["Inventory (:8081)"]
    GW -->|"/api/checkout, orders, webhook"| Chk["Checkout (:8082)"]
    GW -->|"/api/stores, /api/analytics"| Cat["Catalog CQRS (:8083)"]

    Inv --> InvDB[("inventory_db")]
    Chk --> ChkDB[("checkout_db")]
    Cat --> CatDB[("catalog_db")]
    Cat <--> Redis[("Redis / Valkey")]
    GW <--> Redis

    Inv -->|"Outbox Relay"| Kafka["Kafka / Redpanda"]
    Chk -->|"Outbox Relay"| Kafka
    Kafka -->|"inventory.events"| Cat
    Kafka -->|"checkout.events"| Notif["Notifier (:8084)"]
    Notif -->|"poison messages"| DLQ["blinkut.dlq"]
    Kafka -.->|"Offset-0 / DLQ Replay"| Replay["cmd/replay"]
```

---

## 0.1 Data Model (3 Logical Databases + Redis/Valkey)

- **`inventory_db` (`migrations/inventory/001_init.sql`):**
  - `stores(store_id PK, name, city, lat, lng)` — 500 dark stores with geo-coordinates for Haversine nearest-store fallback.
  - `inventory_items(store_id, product_id PK, name, price_cents, is_flash_sale, total_stock, available_stock, reserved_stock, version, updated_at)` — authoritative per-store SKU stock & monotonic `version`.
  - `reservations(id UUID PK, store_id, product_id, user_id, qty, status [HELD|CONFIRMED|RELEASED|EXPIRED], expires_at, created_at, updated_at)` — partial index on `(expires_at) WHERE status = 'HELD'` for `TTLReaper`.
  - `outbox_events(id UUID PK, topic, partition_key, event_type, payload JSONB, headers JSONB, created_at, published_at)` — transactional outbox (`WHERE published_at IS NULL`).
- **`checkout_db` (`migrations/checkout/001_init.sql`):**
  - `orders(id UUID PK, reservation_id UNIQUE, user_id, store_id, product_id, qty, amount_cents, status [PENDING|PAYMENT_PENDING|CONFIRMED|COMPENSATING|FAILED|CANCELLED], payment_intent_id, failure_reason, created_at, updated_at)`.
  - `idempotency_keys(key PK, request_hash, status [IN_PROGRESS|COMPLETED], response_status, response_body JSONB, created_at, expires_at)`.
  - `processed_webhooks(webhook_id PK, received_at)` — webhook deduplication.
  - `outbox_events(...)` — emits `OrderCreated`, `OrderConfirmed`, `OrderCancelled` to `checkout.events`.
- **`catalog_db` (`migrations/catalog/001_init.sql`):**
  - `product_catalog_view(store_id, product_id PK, name, price_cents, available_stock, is_flash_sale, last_event_version, updated_at)` — CQRS read projection guarded by `last_event_version < EXCLUDED.last_event_version`.
  - `processed_events(event_id UUID PK, processed_at)` — idempotent Kafka consumer deduplication.
- **Redis / Valkey Key Spaces:**
  - `catalog:store:<store_id>` (`30s` TTL) & `catalog:store:<store_id>:product:<product_id>` — cached store catalog.
  - `rl:user:<user_id>:<window>` & `rl:ip:<ip>:<window>` — Lua sliding-window rate-limit counters.
  - `notif:dedup:<event_id>` — `SET NX EX` notification deduplication.

---

## 0.2 Key Architectural Trade-Offs

| Decision | Chosen Approach | Alternative Considered | Trade-Off & Rationale |
| :--- | :--- | :--- | :--- |
| **Database Isolation** | 3 logical databases (`inventory_db`, `checkout_db`, `catalog_db`) in one Postgres cluster | Single shared schema or 3 separate Postgres instances | Avoids `outbox_events` table collisions and enforces strict service boundaries while staying within free-tier single-cluster limits. |
| **Outbox Delivery** | Sharded PostgreSQL `FOR UPDATE SKIP LOCKED` polling (`50ms`) | Debezium WAL logical replication | Zero extra JVM/Connect infrastructure; simple to run anywhere (Docker, Aiven, Render); easy to swap to WAL tailing at 10x scale. |
| **Rate Limiter Resilience** | Redis Lua sliding window (`50ms` timeout) + in-memory `rate.Limiter` fallback | Strict fail-closed Redis | Keeps Gateway available and fast even if remote Redis/Valkey experiences transient WAN spikes. |
| **Render Free Tier Topology** | `cmd/allinone` running all 6 services on local loopback inside 1 Web Service | 6 separate Render Web Services | Eliminates inter-service 30–50s free-tier cold starts and fits within Render's 750 free hours/month, while keeping `cmd/*` binaries independently deployable via Docker/Helm. |

---

## 1. Consistency Model: Hybrid Strong + Eventual

Blinkut separates **inventory mutation authority** from **high-fanout catalog reads** using CQRS + Transactional Outbox:

| Boundary | Consistency Guarantee | Mechanism |
| :--- | :--- | :--- |
| **Write Authority (`inventory_db`)** | **Linearizable / Strict ACID** per `(store_id, product_id)` | Single-row conditional `UPDATE ... WHERE available_stock >= $1` + reservation `INSERT` + `outbox_events` `INSERT` inside one PostgreSQL transaction ([repo.go](internal/inventory/adapters/postgres/repo.go)). |
| **Order & Idempotency (`checkout_db`)** | **Strict ACID** per `order_id` and `Idempotency-Key` | Atomic `idempotency_keys` lock row + `orders` mutation + `outbox_events` `INSERT` in one TX ([repo.go](internal/checkout/adapters/postgres/repo.go)). |
| **Catalog Read Model (`catalog_db` + Redis)** | **Sub-second Eventual Consistency** (monotonic per SKU) | Outbox Relay (`50ms` poll) -> Redpanda `inventory.events` -> Catalog consumer commits `processed_events` + `WHERE last_event_version < EXCLUDED.last_event_version`, then invalidates Redis ([repo.go](internal/catalog/adapters/postgres/repo.go)). |

**Why this matters:** Thousands of concurrent shoppers polling `GET /api/stores/{storeId}/products` hit Redis (`30s` TTL) or `catalog_db` via `singleflight` and **never** acquire row locks on `inventory_db.inventory_items`.

---

## 2. Four Hardest Concurrency Races Solved

### A. Concurrent `Reserve` Contention & TTL Reaper Overlap
- **Race:** 1,000 shoppers request the last 10 units simultaneously while the background TTL reaper sweeps expired `HELD` holds.
- **Solution:**
  1. `Reserve` executes `UPDATE inventory_items SET available_stock = available_stock - $1, reserved_stock = reserved_stock + $1, version = version + 1 WHERE store_id = $2 AND product_id = $3 AND available_stock >= $1`—making overselling mathematically impossible at the storage engine level.
  2. `TTLReaper` discovers expired rows using `SELECT id FROM reservations WHERE status = 'HELD' AND expires_at <= $1 ORDER BY expires_at LIMIT $2 FOR UPDATE SKIP LOCKED` ([repo.go](internal/inventory/adapters/postgres/repo.go#L68-L74)), preventing reaper workers from deadlocking against concurrent `Confirm`/`Release` transactions.

### B. Late Payment Webhook Arriving Milliseconds After Reservation TTL Expiration
- **Race:** A shopper's reservation expires at `t = 5m00s` and the TTL reaper restores stock; at `t = 5m01s`, the payment provider delivers a verified `SUCCEEDED` webhook.
- **Solution:** Inside `ProcessSucceededWebhook` ([webhook.go](internal/checkout/application/webhook.go#L153-L220)), Checkout locks the order `FOR UPDATE` and calls Inventory `ConfirmReservation`. `domain.Reservation.CanConfirm` ([inventory.go](internal/inventory/domain/inventory.go#L79-L95)) detects `StatusExpired` / `ExpiresAt <= now` and returns `ErrReservationExpired`. Checkout then transitions the order to `CANCELLED`, writes `OrderCancelled` to `outbox_events`, and calls `payment.InitiateRefund`—protecting zero-oversell while refunding the user.

### C. Concurrent Duplicate `Idempotency-Key` Checkout Calls
- **Race:** A mobile client retries `POST /api/checkout` with the same `Idempotency-Key` while the first request is still mid-flight.
- **Solution:** `IdempotencyGuard` ([idempotency.go](internal/checkout/application/idempotency.go)) acquires a primary-key `IN_PROGRESS` row in `checkout_db.idempotency_keys` with `request_hash = sha256(rawBody)`.
  - Concurrent duplicate with same hash -> returns `409 Conflict` (`Retry-After: 1`) while `IN_PROGRESS`, or replays the exact cached `response_status` + `response_body` once `COMPLETED`.
  - Different payload under same key -> returns `422 Unprocessable Entity`.
  - Crash/panic before completion -> `defer` releases the `IN_PROGRESS` lock so safe retries succeed.

### D. Cold-Cache Stampede & First-Caller Cancellation on Catalog Reads
- **Race:** Redis TTL expires on a hot store (`store-1`), and 5,000 concurrent callers arrive; Caller #1 disconnects after 5ms.
- **Solution:** `Reader.ListByStore` ([reader.go](internal/catalog/application/reader.go)) wraps the Postgres query in `singleflight.Group.DoChan` and detaches the DB context using `context.WithoutCancel(ctx)` with a bounded `2s` DB timeout. Caller #1 exits cleanly on `<-ctx.Done()`, while the single shared DB query completes and broadcasts the result to the other 4,999 callers.

---

## 3. Why Redpanda & Partitioning by `product_id`

1. **Strict Causal Ordering per SKU:** Both `inventory.events` and `checkout.events` are created with `12` partitions and keyed by `product_id`. All `InventorySeeded -> InventoryReserved -> InventoryConfirmed/Released` events for a product land on the same partition in emission order, guaranteeing `last_event_version` advances monotonically without cross-partition race conditions.
2. **Manual Offset Commits + Idempotent Sink:** `cmd/catalog` uses `kgo.DisableAutoCommit()` and calls `CommitRecords` only *after* the PostgreSQL transaction (`processed_events` + `product_catalog_view`) commits.
3. **Deterministic Offset-0 Replay (`cmd/replay`):** Because Redpanda persists an immutable append-only log with zero JVM/ZooKeeper footprint, `--mode=rebuild-catalog` truncates `catalog_db`, resets `catalog-projector` offsets to `earliest`, and deterministically reconstructs the read model. Poison pills isolated in `blinkut.dlq` can be repaired and re-injected via `--mode=replay-dlq`.

---

## 4. What Breaks First at 10x Scale (30,000 RPS / 500k Units) & Migration Plan

### Primary Bottlenecks at 30,000 RPS
1. **Single-Row PostgreSQL Lock Contention on Hot SKUs:** Even with Gateway Waiting Room (`64` active slots per product), `UPDATE inventory_items ... WHERE store_id = $2 AND product_id = $3` serializes all concurrent reservations for a single viral `(store_id, product_id)` behind one Postgres row lock (`XID` lock queue).
2. **`pgxpool` & Single-Instance Postgres Connection Saturation:** At 30k RPS across 10+ Gateway/Inventory pods, connection acquisition latency spikes and outbox polling (`50ms` per Inventory pod) adds read/write overhead on `inventory_db`.
3. **In-Process Gateway Waiting Room Skew:** Per-pod in-memory semaphores (`64` slots/pod) allow `64 * N` concurrent reservations when horizontally scaled behind a load balancer.

### Concrete 10x Migration Plan
1. **Shard `inventory_db` by `store_id`:** Partition/shard Postgres horizontally by `hash(store_id)` across 8–16 shards (since 99% of reservations and stock checks are scoped to a single dark store).
2. **Redis Cluster Atomic Stock Gate + Async Ledger:** Move the hot-path decrement into an atomic Redis Lua `DECRBY` token bucket keyed by `{store_id:product_id}` (populated at flash-sale launch) backed by an asynchronous PostgreSQL reservation/outbox writer pool—dropping write-path p99 from ~12ms to `< 2ms`.
3. **CDC Debezium/WAL Outbox & Partition Scaling:** Replace `50ms` `outbox_events` polling with PostgreSQL logical replication (`pgoutput` WAL tailing) and expand Redpanda `inventory.events` / `checkout.events` from `12` to `64` partitions for higher Catalog & Notifier consumer parallelism.
