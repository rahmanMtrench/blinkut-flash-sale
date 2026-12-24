// Package httpadapter implements the HTTP transport router for the Blinkut AI Ops
// service, exposing POST /api/ops/ask, MCP SSE endpoints (/mcp/sse, /mcp/message),
// health probes, and Prometheus RED metrics.
package httpadapter

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/mcp"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

const maxAskBodyBytes = 64 << 10

// RouterConfig configures the AI Ops HTTP router.
type RouterConfig struct {
	Analyzer  *application.Analyzer
	MCPServer *mcp.Server
	Logger    *slog.Logger
	RED       *metrics.REDMetrics
}

// Handler serves AI Ops HTTP and MCP SSE endpoints.
type Handler struct {
	analyzer *application.Analyzer
	mcp      *mcp.Server
	log      *slog.Logger
}

// NewRouter constructs the AI Ops HTTP handler wired with correlation IDs and RED metrics.
func NewRouter(cfg RouterConfig) http.Handler {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	h := &Handler{
		analyzer: cfg.Analyzer,
		mcp:      cfg.MCPServer,
		log:      cfg.Logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealth)
	mux.HandleFunc("GET /readyz", h.handleReady)
	if cfg.RED != nil {
		mux.Handle("GET /metrics", cfg.RED.Handler())
	}
	mux.HandleFunc("POST /api/ops/ask", h.handleAsk)
	if h.mcp != nil {
		mux.HandleFunc("GET /mcp/sse", h.mcp.HandleSSE)
		mux.HandleFunc("POST /mcp/sse", h.mcp.HandleSSE)
		mux.HandleFunc("POST /mcp/message", h.mcp.HandleMessage)
	}

	var root http.Handler = mux
	if cfg.RED != nil {
		root = cfg.RED.Middleware(func(r *http.Request) string {
			if r.Pattern != "" {
				return r.Pattern
			}
			return r.URL.Path
		})(root)
	}
	return correlation.HTTPMiddleware(root)
}

func (h *Handler) handleHealth(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleReady(w http.ResponseWriter, _ *http.Request) {
	if h.analyzer == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "aiops analyzer not configured")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type askRequest struct {
	Question string `json:"question"`
}

func (h *Handler) handleAsk(w http.ResponseWriter, r *http.Request) {
	if h.analyzer == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "aiops analyzer not configured")
		return
	}

	var req askRequest
	if err := httpx.DecodeJSON(w, r, &req, maxAskBodyBytes); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	resp, err := h.analyzer.Ask(r.Context(), req.Question)
	if err != nil {
		if errors.Is(err, domain.ErrInvalidQuestion) || errors.Is(err, domain.ErrInvalidTimeRange) {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		h.log.ErrorContext(r.Context(), "aiops ask failed", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "internal server error")
		return
	}

	httpx.WriteJSON(w, http.StatusOK, resp)
}
