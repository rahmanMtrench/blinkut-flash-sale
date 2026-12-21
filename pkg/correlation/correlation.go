// Package correlation generates and propagates X-Correlation-ID request identifiers
// across context.Context, HTTP headers, and Redpanda/Kafka record headers.
package correlation

import (
	"context"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

// HeaderXCorrelationID is the canonical HTTP and Kafka header name carrying the trace ID.
const HeaderXCorrelationID = "X-Correlation-ID"

// ctxKey is an unexported type used to prevent context key collisions across packages.
type ctxKey struct{}

// NewID generates a new random UUIDv4 correlation identifier string.
// Safe for concurrent use across goroutines.
func NewID() string {
	return uuid.NewString()
}

// WithContext returns a derived context carrying the provided correlation ID.
// If id is empty or whitespace, the original parent context is returned unchanged.
func WithContext(ctx context.Context, id string) context.Context {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return ctx
	}
	return context.WithValue(ctx, ctxKey{}, trimmed)
}

// FromContext extracts the correlation ID stored in ctx, if present and non-empty.
// Returns ("", false) when ctx is nil or contains no correlation ID.
func FromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	id, ok := ctx.Value(ctxKey{}).(string)
	if !ok || id == "" {
		return "", false
	}
	return id, true
}

// EnsureContext returns the existing correlation ID from ctx if present, or generates
// a new UUIDv4 correlation ID and attaches it to a derived context.
func EnsureContext(ctx context.Context) (context.Context, string) {
	if ctx == nil {
		ctx = context.Background()
	}
	if id, ok := FromContext(ctx); ok {
		return ctx, id
	}
	id := NewID()
	return WithContext(ctx, id), id
}

// HTTPMiddleware extracts X-Correlation-ID from incoming HTTP requests (or generates
// a fresh UUIDv4 if missing/blank), stores it on the request context, and sets
// X-Correlation-ID on the HTTP response headers before invoking next.
func HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		incoming := strings.TrimSpace(r.Header.Get(HeaderXCorrelationID))
		var ctx context.Context
		var id string
		if incoming != "" {
			id = incoming
			ctx = WithContext(r.Context(), id)
		} else {
			ctx, id = EnsureContext(r.Context())
		}
		w.Header().Set(HeaderXCorrelationID, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// InjectHTTP copies the correlation ID from ctx into req's X-Correlation-ID header
// when present. It is a no-op if req is nil or ctx has no correlation ID.
func InjectHTTP(ctx context.Context, req *http.Request) {
	if req == nil {
		return
	}
	if id, ok := FromContext(ctx); ok {
		req.Header.Set(HeaderXCorrelationID, id)
	}
}

// InjectKafkaHeaders returns a slice containing all existing headers with any prior
// X-Correlation-ID replaced by the correlation ID from ctx (if present).
// It does not mutate the caller's underlying header slice beyond copying non-matching entries.
func InjectKafkaHeaders(ctx context.Context, headers []kgo.RecordHeader) []kgo.RecordHeader {
	id, ok := FromContext(ctx)
	if !ok {
		return headers
	}
	out := make([]kgo.RecordHeader, 0, len(headers)+1)
	for _, h := range headers {
		if !strings.EqualFold(h.Key, HeaderXCorrelationID) {
			out = append(out, h)
		}
	}
	return append(out, kgo.RecordHeader{
		Key:   HeaderXCorrelationID,
		Value: []byte(id),
	})
}

// ExtractKafkaHeaders searches Kafka record headers case-insensitively for X-Correlation-ID.
// Returns ("", false) if the header is missing or empty.
func ExtractKafkaHeaders(headers []kgo.RecordHeader) (string, bool) {
	for _, h := range headers {
		if strings.EqualFold(h.Key, HeaderXCorrelationID) {
			val := strings.TrimSpace(string(h.Value))
			if val != "" {
				return val, true
			}
		}
	}
	return "", false
}

// ContextFromKafkaHeaders returns a derived context containing the correlation ID
// extracted from headers, or the original context if none is found.
func ContextFromKafkaHeaders(ctx context.Context, headers []kgo.RecordHeader) context.Context {
	if id, ok := ExtractKafkaHeaders(headers); ok {
		return WithContext(ctx, id)
	}
	return ctx
}
