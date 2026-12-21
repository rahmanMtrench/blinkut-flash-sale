// Package main is the entrypoint for the Blinkut Seed bootstrapper CLI.
// It idempotently seeds 500 dark stores and 20 flash-sale products totaling 50,000 units
// into inventory_db and emits InventorySeeded outbox events for Catalog synchronization.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
)

// main connects to inventory_db, runs the idempotent bootstrap seeder, and exits non-zero on failure.
func main() {
	log := logger.New("seed", slog.LevelInfo, os.Stdout)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ctx, _ = correlation.EnsureContext(ctx)

	dsn := os.Getenv("INVENTORY_DB_URL")
	if dsn == "" {
		dsn = "postgres://blinkut:blinkut_secret@localhost:5432/inventory_db?sslmode=disable"
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.ErrorContext(ctx, "failed to connect to inventory_db", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer pool.Close()

	pgStore, err := NewPgSeedStore(pool)
	if err != nil {
		log.ErrorContext(ctx, "failed to initialize seed store", slog.String("error", err.Error()))
		os.Exit(1)
	}

	stats, err := NewRunner(pgStore).Run(ctx)
	if err != nil {
		log.ErrorContext(ctx, "bootstrap seed failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	log.InfoContext(ctx, "bootstrap seed completed",
		slog.Int64("stores_inserted", stats.StoresInserted),
		slog.Int64("products_inserted", stats.ProductsInserted),
		slog.Int64("stock_inserted", stats.StockInserted),
		slog.Int64("outbox_inserted", stats.OutboxInserted),
	)
}
