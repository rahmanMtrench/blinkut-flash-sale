// Package httpx provides bounded-timeout HTTP servers/clients and standardized
// JSON response and decoding utilities across Blinkut services.
package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"
)

const (
	defaultReadHeaderTimeout = 5 * time.Second
	defaultReadTimeout       = 15 * time.Second
	defaultWriteTimeout      = 15 * time.Second
	defaultIdleTimeout       = 60 * time.Second
)

// ErrorResponse defines the canonical JSON error body returned by Blinkut HTTP handlers.
type ErrorResponse struct {
	Error string `json:"error"`
}

// WriteJSON serializes payload as JSON and writes it with the given HTTP status code.
// Sets Content-Type: application/json; charset=utf-8 before writing status.
func WriteJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

// WriteError writes a JSON ErrorResponse body with the specified HTTP status code.
func WriteError(w http.ResponseWriter, status int, message string) {
	WriteJSON(w, status, ErrorResponse{Error: message})
}

// WriteTooManyRequests writes HTTP 429 with an integer Retry-After header (minimum 1 second)
// and a JSON error payload.
func WriteTooManyRequests(w http.ResponseWriter, retryAfter time.Duration, message string) {
	secs := int(math.Ceil(retryAfter.Seconds()))
	if secs < 1 {
		secs = 1
	}
	w.Header().Set("Retry-After", strconv.Itoa(secs))
	WriteError(w, http.StatusTooManyRequests, message)
}

// DecodeJSON enforces a maximum request body size of maxBytes (defaulting to 1 MiB if <= 0)
// and decodes a single JSON object into dst. Returns an error on oversized, invalid, or trailing payloads.
func DecodeJSON(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) error {
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("httpx: decode json: %w", err)
	}
	if dec.More() {
		return errors.New("httpx: unexpected trailing JSON data")
	}
	return nil
}

// NewServer constructs an *http.Server configured with explicit I/O timeouts to prevent
// slowloris attacks and hung connections.
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: defaultReadHeaderTimeout,
		ReadTimeout:       defaultReadTimeout,
		WriteTimeout:      defaultWriteTimeout,
		IdleTimeout:       defaultIdleTimeout,
	}
}

// NewClient constructs an *http.Client with an explicit request timeout.
// If timeout <= 0, it defaults to 5 seconds.
func NewClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &http.Client{
		Timeout: timeout,
	}
}
