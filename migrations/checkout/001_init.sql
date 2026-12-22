-- Baseline schema for Blinkut Checkout Service (checkout_db).

CREATE TABLE IF NOT EXISTS orders (
    id                UUID PRIMARY KEY,
    reservation_id    UUID UNIQUE NOT NULL,
    user_id           TEXT NOT NULL,
    store_id          TEXT NOT NULL,
    product_id        TEXT NOT NULL,
    qty               INT NOT NULL,
    amount_cents      INT NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('PENDING', 'PAYMENT_PENDING', 'CONFIRMED', 'COMPENSATING', 'FAILED', 'CANCELLED')),
    payment_intent_id TEXT,
    failure_reason    TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_user_id
    ON orders (user_id);

CREATE INDEX IF NOT EXISTS idx_orders_payment_pending
    ON orders (created_at)
    WHERE status = 'PAYMENT_PENDING';

CREATE TABLE IF NOT EXISTS idempotency_keys (
    key             TEXT PRIMARY KEY,
    request_hash    TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    response_status INT,
    response_body   JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_created_at
    ON idempotency_keys (created_at);

CREATE TABLE IF NOT EXISTS processed_webhooks (
    webhook_id  TEXT PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox_events (
    id            UUID PRIMARY KEY,
    topic         TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    payload       JSONB NOT NULL,
    headers       JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events (created_at)
    WHERE published_at IS NULL;
