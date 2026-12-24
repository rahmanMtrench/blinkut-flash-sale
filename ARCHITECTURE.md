# Blinkut Flash Sale — Deep-Dive Architecture Guide

This document explains the distributed systems guarantees, concurrency mechanisms, broker design, and 10x scaling roadmap implemented across the Blinkut Flash Sale backend.

---

## 1. Consistency Model: Hybrid Strong + Eventual

Blinkut separates **inventory mutation authority** from **high-fanout catalog reads** using CQRS + Transactional Outbox:

| Boundary | Consistency Guarantee | Mechanism |
| :--- | :--- | :--- |
| **Write Authority (`inventory_db`)** | **Linearizable / Strict ACID** per `(store_id, product_id)` | Single-row conditional `UPDATE ... WHERE available_stock >= $1` + reservation `INSERT` + `outbox_events` `INSERT` inside one PostgreSQL transaction ([repo.go](file:///d:/freelance/blunkit/internal/inventory/adapters/postgres/repo.go)). |
| **Order & Idempotency (`checkout_db`)** | **Strict ACID** per `order_id` and `Idempotency-Key` | Atomic `idempotency_keys` lock row + `orders` mutation + `outbox_events` `INSERT` in one TX ([repo.go](file:///d:/freelance/blunkit/internal/checkout/adapters/postgres/repo.go)). |
| **Catalog Read Model (`catalog_db` + Redis)** | **Sub-second Eventual Consistency** (monotonic per SKU) | Outbox Relay (`50ms` poll) -> Redpanda `inventory.events` -> Catalog consumer commits `processed_events` + `WHERE last_event_version < EXCLUDED.last_event_version`, then invalidates Redis ([repo.go](file:///d:/freelance/blunkit/internal/catalog/adapters/postgres/repo.go)). |

**Why this matters:** Thousands of concurrent shoppers polling `GET /api/stores/{storeId}/products` hit Redis (`30s` TTL) or `catalog_db` via `singleflight` and **never** acquire row locks on `inventory_db.inventory_items`.

---

## 2. Four Hardest Concurrency Races Solved

### A. Concurrent `Reserve` Contention & TTL Reaper Overlap
- **Race:** 1,000 shoppers request the last 10 units simultaneously while the background TTL reaper sweeps expired `HELD` holds.
- **Solution:**
  1. `Reserve` executes `UPDATE inventory_items SET available_stock = available_stock - $1, reserved_stock = reserved_stock + $1, version = version + 1 WHERE store_id = $2 AND product_id = $3 AND available_stock >= $1`—making overselling mathematically impossible at the storage engine level.
  2. `TTLReaper` discovers expired rows using `SELECT id FROM reservations WHERE status = 'HELD' AND expires_at <= $1 ORDER BY expires_at LIMIT $2 FOR UPDATE SKIP LOCKED` ([repo.go](file:///d:/freelance/blunkit/internal/inventory/adapters/postgres/repo.go#L68-L74)), preventing reaper workers from deadlocking against concurrent `Confirm`/`Release` transactions.

### B. Late Payment Webhook Arriving Milliseconds After Reservation TTL Expiration
- **Race:** A shopper's reservation expires at `t = 5m00s` and the TTL reaper restores stock; at `t = 5m01s`, the payment provider delivers a verified `SUCCEEDED` webhook.
- **Solution:** Inside `ProcessSucceededWebhook` ([webhook.go](file:///d:/freelance/blunkit/internal/checkout/application/webhook.go#L153-L220)), Checkout locks the order `FOR UPDATE` and calls Inventory `ConfirmReservation`. `domain.Reservation.CanConfirm` ([inventory.go](file:///d:/freelance/blunkit/internal/inventory/domain/inventory.go#L79-L95)) detects `StatusExpired` / `ExpiresAt <= now` and returns `ErrReservationExpired`. Checkout then transitions the order to `CANCELLED`, writes `OrderCancelled` to `outbox_events`, and calls `payment.InitiateRefund`—protecting zero-oversell while refunding the user.

### C. Concurrent Duplicate `Idempotency-Key` Checkout Calls
- **Race:** A mobile client retries `POST /api/checkout` with the same `Idempotency-Key` while the first request is still mid-flight.
- **Solution:** `IdempotencyGuard` ([idempotency.go](file:///d:/freelance/blunkit/internal/checkout/application/idempotency.go)) acquires a primary-key `IN_PROGRESS` row in `checkout_db.idempotency_keys` with `request_hash = sha256(rawBody)`.
  - Concurrent duplicate with same hash -> returns `409 Conflict` (`Retry-After: 1`) while `IN_PROGRESS`, or replays the exact cached `response_status` + `response_body` once `COMPLETED`.
  - Different payload under same key -> returns `422 Unprocessable Entity`.
  - Crash/panic before completion -> `defer` releases the `IN_PROGRESS` lock so safe retries succeed.

### D. Cold-Cache Stampede & First-Caller Cancellation on Catalog Reads
- **Race:** Redis TTL expires on a hot store (`store-1`), and 5,000 concurrent callers arrive; Caller #1 disconnects after 5ms.
- **Solution:** `Reader.ListByStore` ([reader.go](file:///d:/freelance/blunkit/internal/catalog/application/reader.go)) wraps the Postgres query in `singleflight.Group.DoChan` and detaches the DB context using `context.WithoutCancel(ctx)` with a bounded `2s` DB timeout. Caller #1 exits cleanly on `<-ctx.Done()`, while the single shared DB query completes and broadcasts the result to the other 4,999 callers.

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
