// Package main is the entrypoint for the Blinkut pure-Go schema and topic migrator.
// It idempotently ensures logical PostgreSQL databases exist, applies SQL migrations
// for inventory_db, checkout_db, and catalog_db, and creates required Kafka topics.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/migrations"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	kafkax "github.com/rahmanMtrench/blinkut-flash-sale/pkg/kafka"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
)

type dbTarget struct {
	name      string
	dsn       string
	migration string
}

func main() {
	log := logger.New("migrate", slog.LevelInfo, os.Stdout)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	targets := []dbTarget{
		{
			name:      "inventory",
			dsn:       envOrDefault("INVENTORY_DB_URL", "postgres://blinkut:blinkut_secret@localhost:5432/inventory_db?sslmode=disable"),
			migration: "inventory/001_init.sql",
		},
		{
			name:      "checkout",
			dsn:       envOrDefault("CHECKOUT_DB_URL", "postgres://blinkut:blinkut_secret@localhost:5432/checkout_db?sslmode=disable"),
			migration: "checkout/001_init.sql",
		},
		{
			name:      "catalog",
			dsn:       envOrDefault("CATALOG_DB_URL", "postgres://blinkut:blinkut_secret@localhost:5432/catalog_db?sslmode=disable"),
			migration: "catalog/001_init.sql",
		},
	}

	for _, t := range targets {
		if err := migrateTarget(ctx, t, log); err != nil {
			log.Error("database migration failed", slog.String("target", t.name), slog.String("error", err.Error()))
			os.Exit(1)
		}
	}

	if envBool("ENSURE_KAFKA_TOPICS", true) {
		brokers := splitCSV(envOrDefault("KAFKA_BROKERS", "localhost:9092"))
		partitions := int32(envInt("KAFKA_TOPIC_PARTITIONS", -1))
		replication := int16(envInt("KAFKA_TOPIC_REPLICATION", -1))
		topics := []string{
			events.TopicInventoryEvents,
			events.TopicCheckoutEvents,
			events.TopicNotificationEvents,
			events.TopicDLQ,
		}
		if err := kafkax.EnsureTopics(ctx, brokers, topics, partitions, replication); err != nil {
			log.Error("kafka topic creation failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		log.Info("kafka topics verified", slog.Int("count", len(topics)))
	}

	log.Info("all migrations completed cleanly")
}

func migrateTarget(ctx context.Context, t dbTarget, log *slog.Logger) error {
	if err := ensureDatabaseExists(ctx, t.dsn, log); err != nil {
		return fmt.Errorf("ensure db: %w", err)
	}

	sqlBytes, err := migrations.FS.ReadFile(t.migration)
	if err != nil {
		return fmt.Errorf("read embedded migration %s: %w", t.migration, err)
	}

	pool, err := pgxpool.New(ctx, t.dsn)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer pool.Close()

	if _, err := pool.Exec(ctx, string(sqlBytes)); err != nil {
		return fmt.Errorf("exec %s: %w", t.migration, err)
	}
	log.Info("applied migration", slog.String("target", t.name), slog.String("file", t.migration))
	return nil
}

func ensureDatabaseExists(ctx context.Context, targetDSN string, log *slog.Logger) error {
	conn, err := connectSingle(ctx, targetDSN)
	if err == nil {
		_ = conn.Close(ctx)
		return nil
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "3D000" {
		return err
	}

	dbName, adminDSNs, parseErr := buildAdminDSNs(targetDSN)
	if parseErr != nil {
		return parseErr
	}

	var adminConn *pgx.Conn
	var errs []error
	for _, adminDSN := range adminDSNs {
		c, cErr := connectSingle(ctx, adminDSN)
		if cErr == nil {
			adminConn = c
			break
		}
		errs = append(errs, cErr)
	}
	if adminConn == nil {
		return fmt.Errorf("database %q missing and admin connection failed: %w", dbName, errors.Join(errs...))
	}
	defer adminConn.Close(ctx)

	stmt := "CREATE DATABASE " + pgx.Identifier{dbName}.Sanitize()
	if _, err := adminConn.Exec(ctx, stmt); err != nil {
		// Ignore duplicate_database (42P04) in case another instance raced.
		if !errors.As(err, &pgErr) || pgErr.Code != "42P04" {
			return fmt.Errorf("create database %q: %w", dbName, err)
		}
	}
	log.Info("created logical database", slog.String("database", dbName))
	return nil
}

func connectSingle(ctx context.Context, dsn string) (*pgx.Conn, error) {
	connCfg, err := parseConnConfig(dsn)
	if err != nil {
		return nil, err
	}
	return pgx.ConnectConfig(ctx, connCfg)
}

func parseConnConfig(dsn string) (*pgx.ConnConfig, error) {
	// Parse via pgxpool.ParseConfig so pool_* parameters (e.g. pool_max_conns=4)
	// are stripped from PostgreSQL startup RuntimeParams.
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	return poolCfg.ConnConfig, nil
}

func buildAdminDSNs(targetDSN string) (string, []string, error) {
	u, err := url.Parse(targetDSN)
	if err != nil {
		return "", nil, fmt.Errorf("parse dsn: %w", err)
	}
	dbName := strings.TrimPrefix(u.Path, "/")
	if dbName == "" {
		return "", nil, errors.New("dsn has empty database name")
	}

	var candidates []string
	if customAdmin := strings.TrimSpace(os.Getenv("POSTGRES_ADMIN_URL")); customAdmin != "" {
		candidates = append(candidates, customAdmin)
	}
	for _, adminDB := range []string{"defaultdb", "postgres"} {
		clone := *u
		clone.Path = "/" + adminDB
		candidates = append(candidates, clone.String())
	}
	return dbName, candidates, nil
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			return b
		}
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			return n
		}
	}
	return fallback
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
