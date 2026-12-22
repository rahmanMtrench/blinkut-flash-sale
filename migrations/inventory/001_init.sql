-- Baseline schema for Blinkut Inventory Service (inventory_db).

CREATE TABLE IF NOT EXISTS stores (
    store_id TEXT PRIMARY KEY,
    name     TEXT NOT NULL,
    city     TEXT NOT NULL,
    lat      DOUBLE PRECISION NOT NULL,
    lng      DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS inventory_items (
    store_id        TEXT NOT NULL REFERENCES stores(store_id) ON DELETE CASCADE,
    product_id      TEXT NOT NULL,
    name            TEXT NOT NULL DEFAULT 'Flash Product',
    price_cents     INT NOT NULL DEFAULT 99900 CHECK (price_cents >= 0),
    is_flash_sale   BOOLEAN NOT NULL DEFAULT TRUE,
    total_stock     INT NOT NULL CHECK (total_stock >= 0),
    available_stock INT NOT NULL CHECK (available_stock >= 0),
    reserved_stock  INT NOT NULL CHECK (reserved_stock >= 0),
    version         BIGINT NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS reservations (
    id         UUID PRIMARY KEY,
    store_id   TEXT NOT NULL,
    product_id TEXT NOT NULL,
    user_id    TEXT NOT NULL,
    qty        INT NOT NULL CHECK (qty > 0),
    status     TEXT NOT NULL CHECK (status IN ('HELD', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (store_id, product_id) REFERENCES inventory_items(store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_reservations_held_expires
    ON reservations (expires_at)
    WHERE status = 'HELD';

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
