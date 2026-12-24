// Package main is the entrypoint for the Blinkut Checkout service.
// It orchestrates the checkout saga, idempotency guard, mock payment provider worker pool,
// signed payment webhook processor, stuck-saga timeout compensator, transactional outbox relay,
// and periodic cleanup.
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

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/clients"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/payment"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/postgres"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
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

// main wires PostgreSQL, Redpanda outbox relay (50ms poll to checkout.events),
// cleanup pruner, Inventory HTTP client, MockProvider 16-worker pool, WebhookProcessor,
// TimeoutCompensator (10s scan), Checkout HTTP server, and graceful LIFO shutdown.
func main() {
	log := logger.New("checkout", slog.LevelInfo, os.Stdout)
	coord := shutdown.New(context.Background(), 10*time.Second)
	defer coord.Stop()

	port := envOrDefault("PORT", "8082")
	dbURL := envOrDefault("CHECKOUT_DB_URL", "postgres://blinkut:blinkut_secret@localhost:5432/checkout_db?sslmode=disable")
	brokers := splitCSV(envOrDefault("KAFKA_BROKERS", "localhost:9092"))
	inventoryURL := envOrDefault("INVENTORY_URL", "http://localhost:8081")
	jwtSecret := envOrDefault("JWT_SECRET", "blinkut-dev-jwt-secret")
	internalSecret := envOrDefault("INTERNAL_AUTH_SECRET", "blinkut-dev-internal-secret")
	webhookSecret := envOrDefault("PAYMENT_WEBHOOK_SECRET", auth.DefaultWebhookSecret)
	paymentTTL := envDuration("CHECKOUT_PAYMENT_TTL", 5*time.Minute)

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
		log.Error("failed to initialize checkout repository", slog.String("error", err.Error()))
		os.Exit(1)
	}

	guard, err := application.NewIdempotencyGuard(repo, 24*time.Hour)
	if err != nil {
		log.Error("failed to initialize idempotency guard", slog.String("error", err.Error()))
		os.Exit(1)
	}

	jwtMgr := auth.NewJWTManager([]byte(jwtSecret))
	internalAuth := auth.NewInternalAuth([]byte(internalSecret), 5*time.Minute)
	invTimeout := envDuration("INVENTORY_TIMEOUT", 5*time.Second)
	invClient := clients.NewInventoryClient(inventoryURL, internalAuth, invTimeout)

	defaultWebhookURL := "http://localhost:" + port + "/api/payments/webhook"
	payCfg := payment.MockConfigFromEnv(defaultWebhookURL, log)
	payProvider := payment.NewMockProvider(payCfg)

	ids := uuidGenerator{}
	clock := utcClock{}

	saga, err := application.NewSagaService(repo, invClient, payProvider, ids, clock, application.SagaConfig{
		InventoryTimeout: invTimeout,
		PaymentTimeout:   5 * time.Second,
		Logger:           log,
	})
	if err != nil {
		log.Error("failed to initialize checkout saga service", slog.String("error", err.Error()))
		os.Exit(1)
	}

	webhookProc, err := application.NewWebhookProcessor(repo, invClient, payProvider, ids, clock, application.WebhookConfig{
		InventoryTimeout: invTimeout,
		CompWorkers:      8,
		CompQueueSize:    512,
		Registerer:       prometheus.DefaultRegisterer,
		Logger:           log,
	})
	if err != nil {
		log.Error("failed to initialize webhook processor", slog.String("error", err.Error()))
		os.Exit(1)
	}

	compensator, err := application.NewTimeoutCompensator(repo, invClient, ids, clock, application.CompensatorConfig{
		PollInterval:     10 * time.Second,
		PaymentTTL:       paymentTTL,
		BatchSize:        100,
		InventoryTimeout: invTimeout,
		Registerer:       prometheus.DefaultRegisterer,
		Logger:           log,
	})
	if err != nil {
		log.Error("failed to initialize timeout compensator", slog.String("error", err.Error()))
		os.Exit(1)
	}

	outboxStore, err := outbox.NewPgStore(pool, events.TopicCheckoutEvents)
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
		Service:      "checkout",
		Topic:        events.TopicCheckoutEvents,
		PollInterval: 50 * time.Millisecond,
		Registerer:   prometheus.DefaultRegisterer,
		Logger:       log,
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
		cleanup.PruneTask{
			Name:      "idempotency_keys",
			Retention: cleanup.DefaultRetention,
			Fn:        cleanup.PgDeleteExpiredIdempotency(pool),
		},
		cleanup.PruneTask{
			Name:      "processed_webhooks",
			Retention: cleanup.DefaultRetention,
			Fn:        cleanup.PgDeleteProcessedWebhooks(pool),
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
	coord.Register("saga-drain", func(ctx context.Context) error {
		return saga.Drain(ctx)
	})
	coord.Register("webhook-comp-drain", func(ctx context.Context) error {
		return webhookProc.Drain(ctx)
	})
	coord.Register("mock-payment-drain", func(ctx context.Context) error {
		return payProvider.Close(ctx)
	})

	payProvider.Start(workersCtx)
	webhookProc.Start(workersCtx)
	startWorker("outbox-relay", relay.Run)
	startWorker("timeout-compensator", compensator.Run)
	startWorker("checkout-pruner", pruner.Run)

	red := metrics.NewRED("checkout", prometheus.DefaultRegisterer)
	router := httpadapter.NewRouter(httpadapter.RouterConfig{
		Saga:           saga,
		Guard:          guard,
		Webhook:        webhookProc,
		WebhookSecret:  webhookSecret,
		JWTManager:     jwtMgr,
		InternalAuth:   internalAuth,
		ReadinessCheck: pool.Ping,
		Logger:         log,
		RED:            red,
	})

	srv := httpx.NewServer(":"+port, router)
	coord.Register("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	go func() {
		log.Info("checkout service listening", slog.String("addr", srv.Addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("checkout server stopped unexpectedly", slog.String("error", err.Error()))
			coord.Stop()
		}
	}()

	if err := coord.Wait(); err != nil {
		log.Error("checkout shutdown error", slog.String("error", err.Error()))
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
