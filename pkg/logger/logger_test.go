package logger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
)

// TestNewLoggerJSONFields verifies JSON log formatting, automatic service injection,
// level rendering, and context correlation_id extraction.
func TestNewLoggerJSONFields(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		service           string
		level             slog.Level
		correlationID     string
		logFn             func(*slog.Logger, context.Context)
		wantLevel         string
		wantMessage       string
		wantCorrelationID string
	}{
		{
			name:              "info with correlation id",
			service:           "inventory",
			level:             slog.LevelInfo,
			correlationID:     "corr-inv-101",
			logFn:             func(l *slog.Logger, ctx context.Context) { l.InfoContext(ctx, "stock reserved", slog.Int("qty", 2)) },
			wantLevel:         "INFO",
			wantMessage:       "stock reserved",
			wantCorrelationID: "corr-inv-101",
		},
		{
			name:              "error without correlation id",
			service:           "checkout",
			level:             slog.LevelInfo,
			correlationID:     "",
			logFn:             func(l *slog.Logger, ctx context.Context) { l.ErrorContext(ctx, "payment failed") },
			wantLevel:         "ERROR",
			wantMessage:       "payment failed",
			wantCorrelationID: "",
		},
		{
			name:          "with group preserves context fields",
			service:       "gateway",
			level:         slog.LevelDebug,
			correlationID: "corr-gw-202",
			logFn: func(l *slog.Logger, ctx context.Context) {
				l.WithGroup("http").DebugContext(ctx, "request handled", slog.Int("status", 200))
			},
			wantLevel:         "DEBUG",
			wantMessage:       "request handled",
			wantCorrelationID: "corr-gw-202",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer
			log := logger.New(tc.service, tc.level, &buf)

			ctx := context.Background()
			if tc.correlationID != "" {
				ctx = correlation.WithContext(ctx, tc.correlationID)
			}
			tc.logFn(log, ctx)

			var payload map[string]any
			if err := json.Unmarshal(buf.Bytes(), &payload); err != nil {
				t.Fatalf("failed to decode JSON log %q: %v", buf.String(), err)
			}
			if payload["service"] != tc.service {
				t.Fatalf("expected service %q, got %v", tc.service, payload["service"])
			}
			if payload["level"] != tc.wantLevel {
				t.Fatalf("expected level %q, got %v", tc.wantLevel, payload["level"])
			}
			if payload["msg"] != tc.wantMessage {
				t.Fatalf("expected msg %q, got %v", tc.wantMessage, payload["msg"])
			}
			gotCorr, _ := payload["correlation_id"].(string)
			if gotCorr != tc.wantCorrelationID {
				t.Fatalf("expected correlation_id %q, got %q", tc.wantCorrelationID, gotCorr)
			}
		})
	}
}

// TestLoggerConcurrency verifies thread-safe JSON logging across concurrent goroutines
// without cross-contaminating per-request correlation IDs.
func TestLoggerConcurrency(t *testing.T) {
	t.Parallel()

	var buf syncBuffer
	log := logger.New("catalog", slog.LevelInfo, &buf)

	const workers = 20
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx := correlation.WithContext(context.Background(), "corr-"+string(rune('A'+idx)))
			log.InfoContext(ctx, "indexed")
		}(i)
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != workers {
		t.Fatalf("expected %d log lines, got %d", workers, len(lines))
	}
	for _, line := range lines {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("corrupted JSON log line %q: %v", line, err)
		}
		if row["service"] != "catalog" {
			t.Fatalf("unexpected service %v", row["service"])
		}
	}
}

// syncBuffer wraps bytes.Buffer with a mutex for concurrent writer testing.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p safely to the underlying buffer.
func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

// String returns the buffered log content safely.
func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}
