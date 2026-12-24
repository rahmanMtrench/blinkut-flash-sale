// Package main is the entrypoint for the Blinkut API Gateway service.
// It hosts edge routing, OpenAPI/Swagger UI docs, evaluation hooks, evaluator-safe
// distributed rate limiting, waiting room load shedding, per-service bulkheads and
// circuit breakers, Prometheus metrics, and graceful LIFO shutdown.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/clients"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/proxy"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/ratelimit"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/redisx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/shutdown"
)

func main() {
	log := logger.New("gateway", slog.LevelInfo, os.Stdout)
	coord := shutdown.New(context.Background(), 10*time.Second)
	defer coord.Stop()

	port := envOrDefault("PORT", "8080")
	jwtSecret := envOrDefault("JWT_SECRET", "blinkut-dev-jwt-secret")
	internalSecret := envOrDefault("INTERNAL_AUTH_SECRET", "blinkut-dev-internal-secret")
	inventoryURL := normalizeServiceURL(envOrDefault("INVENTORY_URL", "http://localhost:8081"))
	checkoutURL := normalizeServiceURL(envOrDefault("CHECKOUT_URL", "http://localhost:8082"))
	catalogURL := normalizeServiceURL(envOrDefault("CATALOG_URL", "http://localhost:8083"))
	notifierURL := normalizeServiceURL(envOrDefault("NOTIFIER_URL", "http://localhost:8084"))
	aiopsURL := normalizeServiceURL(envOrDefault("AIOPS_URL", "http://localhost:8085"))
	grafanaURL := normalizeServiceURL(envOrDefault("GRAFANA_URL", "http://localhost:3000"))
	evalEnabled := os.Getenv("ENABLE_EVAL_HOOKS") == "true"

	userRPS := envInt("USER_RATE_LIMIT_RPS", 10)
	userBurst := envInt("USER_RATE_LIMIT_BURST", 15)
	ipRPS := envInt("IP_RATE_LIMIT_RPS", 5000)
	maxActiveWR := envInt("WAITING_ROOM_MAX_ACTIVE", 64)
	maxQueueWR := envInt("WAITING_ROOM_MAX_QUEUE", 256)
	waitTimeoutMs := envInt("WAIT_TIMEOUT_MS", 1500)

	tokenTTL := time.Hour
	if rawTTL := os.Getenv("EVAL_TOKEN_TTL"); rawTTL != "" {
		if parsed, err := time.ParseDuration(rawTTL); err == nil && parsed > 0 {
			tokenTTL = parsed
		}
	}

	redisCli, err := redisx.NewClientFromEnv(50*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond)
	if err != nil {
		log.Error("failed to initialize redis client", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("redis-client", func(context.Context) error {
		return redisCli.Close()
	})

	limiter, err := ratelimit.NewRedisLimiter(redisCli, ratelimit.Config{
		UserRPS:      userRPS,
		UserBurst:    userBurst,
		IPRPS:        ipRPS,
		IPBurst:      ipRPS,
		RedisTimeout: 50 * time.Millisecond,
		Registerer:   prometheus.DefaultRegisterer,
		Logger:       log,
	})
	if err != nil {
		log.Error("failed to initialize rate limiter", slog.String("error", err.Error()))
		os.Exit(1)
	}
	limiter.Start(coord.Context())
	coord.Register("rate-limiter", func(context.Context) error {
		limiter.Close()
		return nil
	})

	waitingRoom, err := application.NewWaitingRoomManager(application.WaitingRoomConfig{
		MaxActivePerProduct: maxActiveWR,
		MaxQueueDepth:       maxQueueWR,
		WaitTimeout:         time.Duration(waitTimeoutMs) * time.Millisecond,
		Registerer:          prometheus.DefaultRegisterer,
	})
	if err != nil {
		log.Error("failed to initialize waiting room", slog.String("error", err.Error()))
		os.Exit(1)
	}
	coord.Register("waiting-room", func(ctx context.Context) error {
		return waitingRoom.Close(ctx)
	})

	jwtMgr := auth.NewJWTManager([]byte(jwtSecret))
	internalAuth := auth.NewInternalAuth([]byte(internalSecret), 5*time.Minute)

	invTimeout := envDuration("INVENTORY_TIMEOUT", 5*time.Second)
	chkTimeout := envDuration("CHECKOUT_TIMEOUT", 8*time.Second)
	catTimeout := envDuration("CATALOG_TIMEOUT", 3*time.Second)
	evalSyncTimeout := envDuration("EVAL_SYNC_TIMEOUT", 6*time.Second)

	invProxy, err := proxy.NewResilientClient(proxy.ClientConfig{
		ServiceName:   "inventory",
		BaseURL:       inventoryURL,
		Timeout:       invTimeout,
		MaxConcurrent: 128,
		InternalAuth:  internalAuth,
		Registerer:    prometheus.DefaultRegisterer,
	})
	if err != nil {
		log.Error("failed to initialize inventory proxy", slog.String("error", err.Error()))
		os.Exit(1)
	}
	chkProxy, err := proxy.NewResilientClient(proxy.ClientConfig{
		ServiceName:   "checkout",
		BaseURL:       checkoutURL,
		Timeout:       chkTimeout,
		MaxConcurrent: 128,
		InternalAuth:  internalAuth,
		Registerer:    prometheus.DefaultRegisterer,
	})
	if err != nil {
		log.Error("failed to initialize checkout proxy", slog.String("error", err.Error()))
		os.Exit(1)
	}
	catProxy, err := proxy.NewResilientClient(proxy.ClientConfig{
		ServiceName:   "catalog",
		BaseURL:       catalogURL,
		Timeout:       catTimeout,
		MaxConcurrent: 256,
		Registerer:    prometheus.DefaultRegisterer,
	})
	if err != nil {
		log.Error("failed to initialize catalog proxy", slog.String("error", err.Error()))
		os.Exit(1)
	}

	invClient := clients.NewInventoryClient(inventoryURL, internalAuth, invTimeout)
	chkClient := clients.NewCheckoutClient(checkoutURL, internalAuth, chkTimeout)
	catClient := clients.NewCatalogClient(catalogURL, catTimeout)

	evalUC := application.NewEvalSetupUseCase(invClient, catClient, jwtMgr, application.EvalSetupConfig{
		Enabled:      evalEnabled,
		PollInterval: 50 * time.Millisecond,
		SyncTimeout:  evalSyncTimeout,
		TokenTTL:     tokenTTL,
	}).WithCheckoutStats(chkClient)

	red := metrics.NewRED("gateway", prometheus.DefaultRegisterer)
	aiopsProxy := newReverseProxy(aiopsURL, log)
	grafanaRedirectURL := strings.TrimSpace(os.Getenv("GRAFANA_PUBLIC_URL"))
	if grafanaRedirectURL == "" && strings.HasPrefix(grafanaURL, "https://") {
		grafanaRedirectURL = grafanaURL
	}
	var grafanaProxy http.Handler
	if grafanaRedirectURL == "" {
		grafanaProxy = newReverseProxy(grafanaURL, log)
	}
	router := httpadapter.NewRouterWithConfig(httpadapter.RouterConfig{
		EvalSetup:          evalUC,
		JWTManager:         jwtMgr,
		RateLimiter:        limiter,
		WaitingRoom:        waitingRoom,
		InventoryProxy:     invProxy,
		CheckoutProxy:      chkProxy,
		CatalogProxy:       catProxy,
		AIOpsProxy:         aiopsProxy,
		GrafanaProxy:       grafanaProxy,
		GrafanaRedirectURL: grafanaRedirectURL,
		ServiceHealthURLs: map[string]string{
			"inventory": inventoryURL,
			"checkout":  checkoutURL,
			"catalog":   catalogURL,
			"notifier":  notifierURL,
			"aiops":     aiopsURL,
		},
		Logger:         log,
		RED:            red,
	})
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

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func normalizeServiceURL(raw string) string {
	if raw == "" || raw == "disabled" {
		return ""
	}
	if len(raw) >= 7 && (raw[:7] == "http://" || (len(raw) >= 8 && raw[:8] == "https://")) {
		return raw
	}
	return "http://" + raw
}

func envInt(key string, fallback int) int {
	if raw := os.Getenv(key); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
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

func newReverseProxy(target string, log *slog.Logger) http.Handler {
	parsed, err := url.Parse(target)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil
	}
	rp := httputil.NewSingleHostReverseProxy(parsed)
	rp.FlushInterval = -1
	rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, proxyErr error) {
		log.WarnContext(r.Context(), "reverse proxy upstream error",
			slog.String("target", target),
			slog.String("error", proxyErr.Error()),
		)
		httpx.WriteError(w, http.StatusServiceUnavailable, "upstream service unavailable")
	}
	return rp
}
