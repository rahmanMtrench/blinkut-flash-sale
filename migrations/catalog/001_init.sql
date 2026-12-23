-- Baseline schema for Blinkut Catalog CQRS Read Service (catalog_db).

CREATE TABLE IF NOT EXISTS product_catalog_view (
    store_id           TEXT NOT NULL,
    product_id         TEXT NOT NULL,
    name               TEXT NOT NULL,
    price_cents        INT NOT NULL,
    available_stock    INT NOT NULL,
    is_flash_sale      BOOLEAN NOT NULL,
    last_event_version BIGINT NOT NULL DEFAULT 0,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_product_catalog_view_store
    ON product_catalog_view (store_id);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
