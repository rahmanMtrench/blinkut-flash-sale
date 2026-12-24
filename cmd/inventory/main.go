// Package main is the entrypoint for the Blinkut Inventory service.
// It manages flash-sale stock reservations, the transactional outbox relay,
// the concurrent TTL expiration reaper, and periodic outbox cleanup.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/adapters/postgres"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/cleanup"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	kafkax "github.com/rahmanMtrench/blinkut-flash-sale/pkg/kafka"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/outbox"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/shutdown"
	"github.com/twmb/franz-go/pkg/kgo"
)

type uuidGenerator struct{}

func (uuidGenerator) NewID() string { return uuid.NewString() }

type utcClock struct{}

func (utcClock) Now() time.Time { return time.Now().UTC() }

// main wires PostgreSQL, Redpanda outbox relay, TTL reaper, cleanup pruner,
// HTTP server, and graceful LIFO shutdown for the Inventory service.
func main() {
	log := logger.New("inventory", slog.LevelInfo, os.Stdout)
	coord := shutdown.New(context.Background(), 10*time.Second)
	defer coord.Stop()

	port := envOrDefault("PORT", "8081")
	dbURL := envOrDefault("INVENTORY_DB_URL", "postgres://blinkut:blinkut_secret@localhost:5432/inventory_db?sslmode=disable")
	brokers := splitCSV(envOrDefault("KAFKA_BROKERS", "localhost:9092"))
	jwtSecret := envOrDefault("JWT_SECRET", "blinkut-dev-jwt-secret")
	internalSecret := envOrDefault("INTERNAL_AUTH_SECRET", "blinkut-dev-internal-secret")
	reservationTTL := envDuration("RESERVATION_TTL", 5*time.Minute)
	reaperInterval := envDuration("REAPER_INTERVAL", 500*time.Millisecond)
	reaperWorkers := envInt("REAPER_WORKERS", 4)

	initCtx, cancelInit := context.WithTimeout(coord.Context(), 10*time.Second)
	pool, err := pgxpool.New(initCtx, dbURL)
	cancelInit()
	if err != nil {
		log.Error("failed to initialize pgxpool", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("pgxpool", func(context.Context) error {
		pool.Close()
		return nil
	})

	kgoClient, err := kafkax.NewClient(brokers, kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		log.Error("failed to create franz-go kafka client", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("kafka-client", func(context.Context) error {
		kgoClient.Close()
		return nil
	})

	repo, err := postgres.NewRepository(pool)
	if err != nil {
		log.Error("failed to initialize inventory repository", slog.String("error", err.Error()))
		os.Exit(1)
	}

	ids := uuidGenerator{}
	clock := utcClock{}

	svc, err := application.NewServiceWithConfig(repo, ids, clock, application.ServiceConfig{
		Registerer: prometheus.DefaultRegisterer,
	})
	if err != nil {
		log.Error("failed to initialize inventory service", slog.String("error", err.Error()))
		os.Exit(1)
	}

	reaper, err := application.NewTTLReaper(repo, ids, clock, application.ReaperConfig{
		PollInterval: reaperInterval,
		BatchSize:    100,
		ChannelSize:  256,
		NumWorkers:   reaperWorkers,
		Registerer:   prometheus.DefaultRegisterer,
		Logger:       log,
	})
	if err != nil {
		log.Error("failed to initialize ttl reaper", slog.String("error", err.Error()))
		os.Exit(1)
	}

	outboxStore, err := outbox.NewPgStore(pool, events.TopicInventoryEvents)
	if err != nil {
		log.Error("failed to initialize outbox store", slog.String("error", err.Error()))
		os.Exit(1)
	}
	broker, err := outbox.NewFranzBroker(kgoClient)
	if err != nil {
		log.Error("failed to initialize kafka broker adapter", slog.String("error", err.Error()))
		os.Exit(1)
	}
	relay, err := outbox.NewRelay(outboxStore, broker, outbox.Config{
		Service:        "inventory",
		Topic:          events.TopicInventoryEvents,
		PollInterval:   50 * time.Millisecond,
		BatchSize:      400,
		NumWorkers:     32,
		PublishTimeout: 10 * time.Second,
		Registerer:     prometheus.DefaultRegisterer,
		Logger:         log,
	})
	if err != nil {
		log.Error("failed to initialize outbox relay", slog.String("error", err.Error()))
		os.Exit(1)
	}

	pruner := cleanup.New(
		cleanup.Config{Logger: log},
		cleanup.PruneTask{
			Name:      "outbox_events",
			Retention: cleanup.DefaultRetention,
			Fn:        cleanup.PgDeletePublishedOutbox(pool),
		},
	)

	workersCtx, cancelWorkers := context.WithCancel(coord.Context())
	var workersWG sync.WaitGroup
	startWorker := func(name string, fn func(context.Context) error) {
		workersWG.Add(1)
		go func() {
			defer workersWG.Done()
			if err := fn(workersCtx); err != nil && workersCtx.Err() == nil {
				log.Error("background worker stopped unexpectedly",
					slog.String("worker", name),
					slog.String("error", err.Error()),
				)
				coord.Stop()
			}
		}()
	}

	coord.Register("background-workers", func(ctx context.Context) error {
		cancelWorkers()
		done := make(chan struct{})
		go func() {
			workersWG.Wait()
			close(done)
		}()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	startWorker("outbox-relay", relay.Run)
	startWorker("ttl-reaper", reaper.Run)
	startWorker("outbox-pruner", pruner.Run)

	jwtMgr := auth.NewJWTManager([]byte(jwtSecret))
	internalAuth := auth.NewInternalAuth([]byte(internalSecret), 5*time.Minute)
	red := metrics.NewRED("inventory", prometheus.DefaultRegisterer)

	router := httpadapter.NewRouter(httpadapter.RouterConfig{
		Service:        svc,
		JWTManager:     jwtMgr,
		InternalAuth:   internalAuth,
		ReadinessCheck: pool.Ping,
		ReservationTTL: reservationTTL,
		Logger:         log,
		RED:            red,
	})

	srv := httpx.NewServer(":"+port, router)
	coord.Register("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	go func() {
		log.Info("inventory service listening", slog.String("addr", srv.Addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("inventory server stopped unexpectedly", slog.String("error", err.Error()))
			coord.Stop()
		}
	}()

	if err := coord.Wait(); err != nil {
		log.Error("inventory shutdown error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if raw := os.Getenv(key); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if raw := os.Getenv(key); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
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
