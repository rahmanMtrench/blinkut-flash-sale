// Package main is the entrypoint for the Blinkut AI Ops copilot and MCP server.
// It supports --transport=http (serving POST /api/ops/ask, GET /mcp/sse, /healthz,
// /readyz, and /metrics) and --transport=stdio (for Claude/Cursor MCP integration).
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/health"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/llm"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/loki"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/mcp"
	promadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/shutdown"
)

type utcClock struct{}

func (utcClock) Now() time.Time { return time.Now().UTC() }

func main() {
	transport := flag.String("transport", "http", "Transport mode: http or stdio")
	flag.Parse()

	logDest := os.Stdout
	if *transport == "stdio" {
		// Keep stdout strictly reserved for JSON-RPC frames in MCP stdio mode.
		logDest = os.Stderr
	}
	log := logger.New("aiops", slog.LevelInfo, logDest)

	coord := shutdown.New(context.Background(), 10*time.Second)
	defer coord.Stop()

	promURL := envOrDefault("PROMETHEUS_URL", "http://localhost:9090")
	lokiURL := envOrDefault("LOKI_URL", "http://localhost:3100")
	fallbackPath := os.Getenv("AIOPS_FALLBACK_LOG_FILE")

	var fallbackLogs ports.LogsReader = loki.NewInMemoryLogsReader(nil)
	if fallbackPath != "" {
		if fileReader, err := loki.NewJSONLReaderFromFile(fallbackPath); err == nil {
			fallbackLogs = fileReader
		} else {
			log.Warn("aiops fallback log file unavailable, using empty in-memory reader",
				slog.String("path", fallbackPath),
				slog.String("error", err.Error()),
			)
		}
	}

	promClient := promadapter.NewClient(promURL, 3*time.Second)
	lokiClient := loki.NewClient(lokiURL, 3*time.Second, fallbackLogs)
	synth := llm.NewSynthesizer(llm.Config{
		GeminiAPIKey: os.Getenv("GEMINI_API_KEY"),
		GeminiModel:  os.Getenv("GEMINI_MODEL"),
		OpenAIAPIKey: os.Getenv("OPENAI_API_KEY"),
		OpenAIModel:  os.Getenv("OPENAI_MODEL"),
		Timeout:      envDuration("AIOPS_LLM_TIMEOUT", 10*time.Second),
	})

	port := envOrDefault("PORT", "8085")
	healthChecker := health.NewChecker(map[string]string{
		"gateway":   envOrDefault("GATEWAY_URL", "http://localhost:8080"),
		"inventory": envOrDefault("INVENTORY_URL", "http://localhost:8081"),
		"checkout":  envOrDefault("CHECKOUT_URL", "http://localhost:8082"),
		"catalog":   envOrDefault("CATALOG_URL", "http://localhost:8083"),
		"notifier":  envOrDefault("NOTIFIER_URL", "http://localhost:8084"),
		"aiops":     envOrDefault("AIOPS_URL", "http://localhost:"+port),
	}, 500*time.Millisecond)

	analyzer, err := application.NewAnalyzer(promClient, lokiClient, synth, healthChecker, utcClock{})
	if err != nil {
		log.Error("failed to initialize aiops analyzer", slog.String("error", err.Error()))
		os.Exit(1)
	}
	mcpServer := mcp.NewServer(analyzer)

	if *transport == "stdio" {
		if err := mcpServer.ServeStdio(coord.Context(), os.Stdin, os.Stdout); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("mcp stdio server stopped with error", slog.String("error", err.Error()))
			os.Exit(1)
		}
		return
	}

	red := metrics.NewRED("aiops", prometheus.DefaultRegisterer)
	router := httpadapter.NewRouter(httpadapter.RouterConfig{
		Analyzer:  analyzer,
		MCPServer: mcpServer,
		Logger:    log,
		RED:       red,
	})

	srv := httpx.NewServer(":"+port, router)
	coord.Register("http-server", func(ctx context.Context) error {
		return srv.Shutdown(ctx)
	})

	go func() {
		log.Info("aiops service listening", slog.String("addr", srv.Addr), slog.String("transport", *transport))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("aiops server stopped unexpectedly", slog.String("error", err.Error()))
			coord.Stop()
		}
	}()

	if err := coord.Wait(); err != nil {
		log.Error("aiops shutdown error", slog.String("error", err.Error()))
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
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
		if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	return fallback
}
