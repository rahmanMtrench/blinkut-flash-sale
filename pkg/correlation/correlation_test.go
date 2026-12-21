package correlation_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestNewID verifies that generated correlation IDs are valid UUIDv4 values
// and remain unique under concurrent generation.
func TestNewID(t *testing.T) {
	t.Parallel()

	const workers = 32
	ids := make(chan string, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids <- correlation.NewID()
		}()
	}
	wg.Wait()
	close(ids)

	seen := make(map[string]struct{}, workers)
	for id := range ids {
		parsed, err := uuid.Parse(id)
		if err != nil {
			t.Fatalf("NewID() returned invalid UUID %q: %v", id, err)
		}
		if parsed.Version() != 4 {
			t.Fatalf("NewID() expected UUIDv4, got v%d (%q)", parsed.Version(), id)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("NewID() produced duplicate ID %q", id)
		}
		seen[id] = struct{}{}
	}
}

// TestContextRoundTrip verifies storing, retrieving, and ensuring correlation IDs in context.
func TestContextRoundTrip(t *testing.T) {
	t.Parallel()

	if got, ok := correlation.FromContext(context.Background()); ok || got != "" {
		t.Fatalf("expected empty correlation ID on background context, got (%q, %v)", got, ok)
	}

	ctx := correlation.WithContext(context.Background(), "corr-abc-123")
	if got, ok := correlation.FromContext(ctx); !ok || got != "corr-abc-123" {
		t.Fatalf("expected (corr-abc-123, true), got (%q, %v)", got, ok)
	}

	ensuredCtx, ensuredID := correlation.EnsureContext(context.Background())
	if ensuredID == "" {
		t.Fatal("EnsureContext() returned empty ID")
	}
	if got, ok := correlation.FromContext(ensuredCtx); !ok || got != ensuredID {
		t.Fatalf("EnsureContext() did not attach ID to context: got (%q, %v)", got, ok)
	}

	sameCtx, sameID := correlation.EnsureContext(ctx)
	if sameID != "corr-abc-123" {
		t.Fatalf("EnsureContext() overwrote existing ID with %q", sameID)
	}
	if got, _ := correlation.FromContext(sameCtx); got != "corr-abc-123" {
		t.Fatalf("EnsureContext() context lost existing ID, got %q", got)
	}
}

// TestHTTPMiddleware verifies incoming X-Correlation-ID extraction, fallback generation,
// and response header propagation.
func TestHTTPMiddleware(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		incomingHeader string
		wantExact      string
	}{
		{
			name:           "preserves incoming header",
			incomingHeader: "req-trace-999",
			wantExact:      "req-trace-999",
		},
		{
			name:           "generates when missing",
			incomingHeader: "",
		},
		{
			name:           "generates when whitespace only",
			incomingHeader: "   ",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var ctxID string
			h := correlation.HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				id, ok := correlation.FromContext(r.Context())
				if !ok || id == "" {
					t.Fatal("expected correlation ID in request context")
				}
				ctxID = id
				w.WriteHeader(http.StatusOK)
			}))

			req := httptest.NewRequest(http.MethodGet, "/v1/catalog", nil)
			if tc.incomingHeader != "" {
				req.Header.Set(correlation.HeaderXCorrelationID, tc.incomingHeader)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			respID := rec.Header().Get(correlation.HeaderXCorrelationID)
			if respID == "" {
				t.Fatal("expected X-Correlation-ID on response header")
			}
			if respID != ctxID {
				t.Fatalf("response header %q != context ID %q", respID, ctxID)
			}
			if tc.wantExact != "" && ctxID != tc.wantExact {
				t.Fatalf("expected %q, got %q", tc.wantExact, ctxID)
			}
			if tc.wantExact == "" {
				if _, err := uuid.Parse(ctxID); err != nil {
					t.Fatalf("expected generated UUID, got %q: %v", ctxID, err)
				}
			}
		})
	}
}

// TestInjectHTTP verifies outbound HTTP header injection from context.
func TestInjectHTTP(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequest(http.MethodPost, "http://inventory/reserve", nil)
	ctx := correlation.WithContext(context.Background(), "corr-http-77")
	correlation.InjectHTTP(ctx, req)

	if got := req.Header.Get(correlation.HeaderXCorrelationID); got != "corr-http-77" {
		t.Fatalf("expected injected header corr-http-77, got %q", got)
	}
}

// TestKafkaHeaders verifies round-trip propagation of X-Correlation-ID in franz-go headers.
func TestKafkaHeaders(t *testing.T) {
	t.Parallel()

	ctx := correlation.WithContext(context.Background(), "corr-kafka-42")
	existing := []kgo.RecordHeader{
		{Key: "event_type", Value: []byte("stock.reserved")},
		{Key: correlation.HeaderXCorrelationID, Value: []byte("stale-id")},
	}

	headers := correlation.InjectKafkaHeaders(ctx, existing)
	gotID, ok := correlation.ExtractKafkaHeaders(headers)
	if !ok || gotID != "corr-kafka-42" {
		t.Fatalf("expected (corr-kafka-42, true), got (%q, %v)", gotID, ok)
	}

	extractedCtx := correlation.ContextFromKafkaHeaders(context.Background(), headers)
	ctxID, ok := correlation.FromContext(extractedCtx)
	if !ok || ctxID != "corr-kafka-42" {
		t.Fatalf("expected context ID corr-kafka-42, got (%q, %v)", ctxID, ok)
	}
}
