// Package main is the entrypoint for the Blinkut Catalog CQRS read service.
// It consumes inventory.events from Redpanda in consumer group catalog-projector,
// updates product_catalog_view in catalog_db, invalidates Redis cache keys, and
// serves GET /api/stores/{storeId}/products with singleflight protection.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/adapters/http"
	kafkaadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/adapters/kafka"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/adapters/postgres"
	redisadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/adapters/redis"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/shutdown"
	goredis "github.com/redis/go-redis/v9"
)

func main() {
	log := logger.New("catalog", slog.LevelInfo, os.Stdout)
	coord := shutdown.New(context.Background(), 10*time.Second)
	defer coord.Stop()

	port := envOrDefault("PORT", "8083")
	dbURL := envOrDefault("CATALOG_DB_URL", "postgres://blinkut:blinkut_secret@localhost:5432/catalog_db?sslmode=disable")
	redisAddr := envOrDefault("REDIS_ADDR", "localhost:6379")
	brokers := splitCSV(envOrDefault("KAFKA_BROKERS", "localhost:9092"))
	groupID := envOrDefault("KAFKA_GROUP_ID", "catalog-projector")

	initCtx, cancelInit := context.WithTimeout(coord.Context(), 10*time.Second)
	pool, err := pgxpool.New(initCtx, dbURL)
	cancelInit()
	if err != nil {
		log.Error("failed to initialize catalog pgxpool", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("pgxpool", func(context.Context) error {
		pool.Close()
		return nil
	})

	redisClient := goredis.NewClient(&goredis.Options{
		Addr:         redisAddr,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
	})
	coord.Register("redis-client", func(context.Context) error {
		return redisClient.Close()
	})

	cache, err := redisadapter.NewCache(redisClient)
	if err != nil {
		log.Error("failed to initialize catalog redis cache", slog.String("error", err.Error()))
		os.Exit(1)
	}

	repo, err := postgres.NewRepository(pool)
	if err != nil {
		log.Error("failed to initialize catalog repository", slog.String("error", err.Error()))
		os.Exit(1)
	}

	velocity := application.NewVelocityTracker(application.VelocityConfig{})

	projector, err := application.NewProjector(repo, cache, application.ProjectorConfig{
		CacheTTL:   30 * time.Second,
		DBTimeout:  2 * time.Second,
		Registerer: prometheus.DefaultRegisterer,
		Velocity:   velocity,
		Logger:     log,
	})
	if err != nil {
		log.Error("failed to initialize catalog projector", slog.String("error", err.Error()))
		os.Exit(1)
	}

	reader, err := application.NewReader(repo, cache, application.ReaderConfig{
		CacheTTL:  30 * time.Second,
		DBTimeout: 2 * time.Second,
		Logger:    log,
	})
	if err != nil {
		log.Error("failed to initialize catalog reader", slog.String("error", err.Error()))
		os.Exit(1)
	}

	kgoClient, err := kafkaadapter.NewGroupClient(brokers, groupID, events.TopicInventoryEvents)
	if err != nil {
		log.Error("failed to initialize catalog kafka consumer", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("kafka-consumer-client", func(context.Context) error {
		kgoClient.Close()
		return nil
	})

	consumer, err := kafkaadapter.NewConsumer(kgoClient, projector, log)
	if err != nil {
		log.Error("failed to initialize catalog consumer wrapper", slog.String("error", err.Error()))
		os.Exit(1)
	}

	workersCtx, cancelWorkers := context.WithCancel(coord.Context())
	velocity.Start(workersCtx)
	var workersWG sync.WaitGroup
	workersWG.Add(1)
	go func() {
		defer workersWG.Done()
		if err := consumer.Run(workersCtx); err != nil && workersCtx.Err() == nil {
			log.Error("catalog consumer stopped unexpectedly", slog.String("error", err.Error()))
			coord.Stop()
		}
	}()

	coord.Register("catalog-consumer", func(ctx context.Context) error {
		cancelWorkers()
		kgoClient.Close()
		done := make(chan struct{})
		go func() {
			workersWG.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
		return velocity.Drain(ctx)
	})

	red := metrics.NewRED("catalog", prometheus.DefaultRegisterer)
	router := httpadapter.NewRouter(httpadapter.RouterConfig{
		Reader:         reader,
		Velocity:       velocity,
		ReadinessCheck: pool.Ping,
		Logger:         log,
		RED:            red,
	})

	srv := httpx.NewServer(":"+port, router)
	coord.Register("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	go func() {
		log.Info("catalog service listening", slog.String("addr", srv.Addr), slog.String("group", groupID))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("catalog server stopped unexpectedly", slog.String("error", err.Error()))
			coord.Stop()
		}
	}()

	if err := coord.Wait(); err != nil {
		log.Error("catalog shutdown error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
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
