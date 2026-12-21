// Package main is the entrypoint for the Blinkut API Gateway service.
// It hosts edge routing, OpenAPI/Swagger UI docs, evaluation hooks, metrics, and graceful shutdown.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/clients"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/shutdown"
)

// main wires Gateway dependencies, starts the HTTP server, and blocks until graceful shutdown.
func main() {
	log := logger.New("gateway", slog.LevelInfo, os.Stdout)
	coord := shutdown.New(context.Background(), 10*time.Second)
	defer coord.Stop()

	port := envOrDefault("PORT", "8080")
	jwtSecret := envOrDefault("JWT_SECRET", "blinkut-dev-jwt-secret")
	internalSecret := envOrDefault("INTERNAL_AUTH_SECRET", "blinkut-dev-internal-secret")
	inventoryURL := envOrDefault("INVENTORY_URL", "http://localhost:8081")
	catalogURL := envOrDefault("CATALOG_URL", "http://localhost:8083")
	evalEnabled := os.Getenv("ENABLE_EVAL_HOOKS") == "true"

	tokenTTL := time.Hour
	if rawTTL := os.Getenv("EVAL_TOKEN_TTL"); rawTTL != "" {
		if parsed, err := time.ParseDuration(rawTTL); err == nil && parsed > 0 {
			tokenTTL = parsed
		}
	}

	jwtMgr := auth.NewJWTManager([]byte(jwtSecret))
	internalAuth := auth.NewInternalAuth([]byte(internalSecret), 5*time.Minute)
	invClient := clients.NewInventoryClient(inventoryURL, internalAuth, 2*time.Second)
	catClient := clients.NewCatalogClient(catalogURL, 500*time.Millisecond)

	evalUC := application.NewEvalSetupUseCase(invClient, catClient, jwtMgr, application.EvalSetupConfig{
		Enabled:      evalEnabled,
		PollInterval: 50 * time.Millisecond,
		SyncTimeout:  1 * time.Second,
		TokenTTL:     tokenTTL,
	})

	red := metrics.NewRED("gateway", prometheus.DefaultRegisterer)
	router := httpadapter.NewRouter(evalUC, log, red)
	srv := httpx.NewServer(":"+port, router)

	coord.Register("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	go func() {
		log.Info("gateway listening", slog.String("addr", srv.Addr), slog.Bool("eval_hooks", evalEnabled))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("gateway server stopped unexpectedly", slog.String("error", err.Error()))
			coord.Stop()
		}
	}()

	if err := coord.Wait(); err != nil {
		log.Error("gateway shutdown error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

// envOrDefault returns the named environment variable or fallback if unset or empty.
func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
