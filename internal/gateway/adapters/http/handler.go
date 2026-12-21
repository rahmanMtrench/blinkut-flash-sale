// Package httpadapter implements the HTTP transport router, Swagger UI docs endpoint,
// and evaluation setup handler for the Blinkut API Gateway.
package httpadapter

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/rahmanMtrench/blinkut-flash-sale/api"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

const swaggerHTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Blinkut Flash Sale API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = function() {
      window.ui = SwaggerUIBundle({
        url: "/openapi.yaml",
        dom_id: "#swagger-ui",
        deepLinking: true,
        presets: [SwaggerUIBundle.presets.apis]
      });
    };
  </script>
</body>
</html>
`

// Handler serves HTTP endpoints for the Blinkut API Gateway.
type Handler struct {
	evalSetup *application.EvalSetupUseCase
	log       *slog.Logger
}

// NewRouter constructs the Gateway HTTP handler wired with correlation ID propagation,
// Prometheus RED instrumentation, /openapi.yaml, /docs, /healthz, /metrics, and /api/eval/setup.
func NewRouter(evalSetup *application.EvalSetupUseCase, log *slog.Logger, red *metrics.REDMetrics) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	h := &Handler{
		evalSetup: evalSetup,
		log:       log,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealth)
	mux.HandleFunc("GET /openapi.yaml", h.handleOpenAPI)
	mux.HandleFunc("GET /docs", h.handleDocs)
	mux.HandleFunc("POST /api/eval/setup", h.handleEvalSetup)
	if red != nil {
		mux.Handle("GET /metrics", red.Handler())
	}

	var root http.Handler = mux
	if red != nil {
		root = red.Middleware(func(r *http.Request) string {
			if r.Pattern != "" {
				return r.Pattern
			}
			return r.URL.Path
		})(root)
	}
	return correlation.HTTPMiddleware(root)
}

// handleHealth responds 200 OK for container health probes.
func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleOpenAPI serves the embedded api/openapi.yaml contract.
func (h *Handler) handleOpenAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(api.OpenAPISpec)
}

// handleDocs serves an interactive Swagger UI page configured to load /openapi.yaml.
func (h *Handler) handleDocs(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(swaggerHTML))
}

// handleEvalSetup decodes an EvalSetupRequest, invokes EvalSetupUseCase, and writes
// the exact JSON response or mapped HTTP error status.
func (h *Handler) handleEvalSetup(w http.ResponseWriter, r *http.Request) {
	if h.evalSetup == nil {
		httpx.WriteError(w, http.StatusNotFound, "eval hooks are disabled")
		return
	}

	var req domain.EvalSetupRequest
	if err := httpx.DecodeJSON(w, r, &req, 1<<20); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	resp, err := h.evalSetup.Execute(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrEvalHooksDisabled):
			httpx.WriteError(w, http.StatusNotFound, "not found")
		case errors.Is(err, domain.ErrInvalidEvalSetup):
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, domain.ErrCatalogSyncTimeout):
			h.log.WarnContext(r.Context(), "eval setup catalog sync timeout", slog.String("error", err.Error()))
			httpx.WriteError(w, http.StatusGatewayTimeout, err.Error())
		default:
			h.log.ErrorContext(r.Context(), "eval setup failed", slog.String("error", err.Error()))
			httpx.WriteError(w, http.StatusBadGateway, err.Error())
		}
		return
	}

	httpx.WriteJSON(w, http.StatusOK, resp)
}
