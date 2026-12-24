// Package main is the entrypoint for the Blinkut Notifier worker pool service.
// It consumes checkout.events, dispatches simulated SMS/Email notifications through
// a 16-worker bounded pool with Redis deduplication, retries 3x with exponential backoff,
// and routes poison messages to blinkut.dlq.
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

	"github.com/prometheus/client_golang/prometheus"
	kafkaadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/adapters/kafka"
	redisadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/adapters/redis"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/adapters/sender"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	kafkax "github.com/rahmanMtrench/blinkut-flash-sale/pkg/kafka"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/redisx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/shutdown"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	log := logger.New("notifier", slog.LevelInfo, os.Stdout)
	coord := shutdown.New(context.Background(), 10*time.Second)
	defer coord.Stop()

	port := envOrDefault("PORT", "8084")
	brokers := splitCSV(envOrDefault("KAFKA_BROKERS", "localhost:9092"))
	groupID := envOrDefault("KAFKA_GROUP_ID", "notifier-worker")

	redisClient, err := redisx.NewClientFromEnv(2*time.Second, 500*time.Millisecond, 500*time.Millisecond)
	if err != nil {
		log.Error("failed to initialize notifier redis client", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("redis-client", func(context.Context) error {
		return redisClient.Close()
	})

	dedup, err := redisadapter.NewDeduplicator(redisClient)
	if err != nil {
		log.Error("failed to initialize notifier deduplicator", slog.String("error", err.Error()))
		os.Exit(1)
	}

	prodClient, err := kafkax.NewClient(brokers, kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		log.Error("failed to initialize dlq kafka producer", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("dlq-producer-client", func(context.Context) error {
		prodClient.Close()
		return nil
	})

	dlqProd, err := kafkaadapter.NewDLQProducer(prodClient)
	if err != nil {
		log.Error("failed to wrap dlq producer", slog.String("error", err.Error()))
		os.Exit(1)
	}

	pool, err := application.NewWorkerPool(dedup, sender.NewSimulatedSender(log), dlqProd, application.Config{
		Workers:    16,
		QueueSize:  256,
		Registerer: prometheus.DefaultRegisterer,
		Logger:     log,
	})
	if err != nil {
		log.Error("failed to initialize notifier worker pool", slog.String("error", err.Error()))
		os.Exit(1)
	}

	consClient, err := kafkaadapter.NewGroupClient(brokers, groupID, events.TopicCheckoutEvents)
	if err != nil {
		log.Error("failed to initialize notifier kafka consumer", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("kafka-consumer-client", func(context.Context) error {
		consClient.Close()
		return nil
	})

	consumer, err := kafkaadapter.NewConsumer(consClient, pool, log)
	if err != nil {
		log.Error("failed to initialize notifier consumer wrapper", slog.String("error", err.Error()))
		os.Exit(1)
	}

	workersCtx, cancelWorkers := context.WithCancel(coord.Context())
	pool.Start(workersCtx)

	var workersWG sync.WaitGroup
	workersWG.Add(1)
	go func() {
		defer workersWG.Done()
		if err := consumer.Run(workersCtx); err != nil && workersCtx.Err() == nil {
			log.Error("notifier consumer stopped unexpectedly", slog.String("error", err.Error()))
			coord.Stop()
		}
	}()

	coord.Register("notifier-workers", func(ctx context.Context) error {
		cancelWorkers()
		consClient.Close()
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
		return pool.Drain(ctx)
	})

	red := metrics.NewRED("notifier", prometheus.DefaultRegisterer)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := redisClient.Ping(r.Context()).Err(); err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "notifier not ready")
			return
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.Handle("GET /metrics", red.Handler())

	srv := httpx.NewServer(":"+port, correlation.HTTPMiddleware(red.Middleware(nil)(mux)))
	coord.Register("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	go func() {
		log.Info("notifier service listening", slog.String("addr", srv.Addr), slog.String("group", groupID))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("notifier server stopped unexpectedly", slog.String("error", err.Error()))
			coord.Stop()
		}
	}()

	if err := coord.Wait(); err != nil {
		log.Error("notifier shutdown error", slog.String("error", err.Error()))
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
