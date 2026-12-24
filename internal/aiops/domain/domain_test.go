package domain_test

import (
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
)

func TestParseQuestion(t *testing.T) {
	t.Parallel()

	refNow := time.Date(2026, 12, 24, 20, 5, 0, 0, time.UTC)

	tests := []struct {
		name           string
		question       string
		wantService    string
		wantAnchored   bool
		wantStart      time.Time
		wantEnd        time.Time
		wantAltPresent bool
		wantAltStart   time.Time
	}{
		{
			name:           "bare 20:03 checkout question builds +-2m UTC primary and IST alt",
			question:       "why did checkout errors spike at 20:03?",
			wantService:    "checkout",
			wantAnchored:   true,
			wantStart:      time.Date(2026, 12, 24, 20, 1, 0, 0, time.UTC),
			wantEnd:        time.Date(2026, 12, 24, 20, 5, 0, 0, time.UTC),
			wantAltPresent: true,
			wantAltStart:   time.Date(2026, 12, 24, 14, 31, 0, 0, time.UTC),
		},
		{
			name:           "explicit IST anchor converts to UTC",
			question:       "inventory outbox lag at 20:03 IST",
			wantService:    "inventory",
			wantAnchored:   true,
			wantStart:      time.Date(2026, 12, 24, 14, 31, 0, 0, time.UTC),
			wantEnd:        time.Date(2026, 12, 24, 14, 35, 0, 0, time.UTC),
			wantAltPresent: false,
		},
		{
			name:           "explicit UTC anchor has no alt window",
			question:       "gateway 429 load sheds at 20:03 UTC",
			wantService:    "gateway",
			wantAnchored:   true,
			wantStart:      time.Date(2026, 12, 24, 20, 1, 0, 0, time.UTC),
			wantEnd:        time.Date(2026, 12, 24, 20, 5, 0, 0, time.UTC),
			wantAltPresent: false,
		},
		{
			name:         "omitted time defaults to last 15 minutes and all services",
			question:     "why are errors spiking right now?",
			wantService:  "all",
			wantAnchored: false,
			wantStart:    refNow.Add(-15 * time.Minute),
			wantEnd:      refNow,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := domain.ParseQuestion(tc.question, refNow)
			if got.Service != tc.wantService {
				t.Fatalf("Service = %q, want %q", got.Service, tc.wantService)
			}
			if got.HasTimeAnchor != tc.wantAnchored {
				t.Fatalf("HasTimeAnchor = %v, want %v", got.HasTimeAnchor, tc.wantAnchored)
			}
			if !got.PrimaryWindow.Start.Equal(tc.wantStart) || !got.PrimaryWindow.End.Equal(tc.wantEnd) {
				t.Fatalf("PrimaryWindow = [%s, %s], want [%s, %s]",
					got.PrimaryWindow.Start, got.PrimaryWindow.End, tc.wantStart, tc.wantEnd)
			}
			if tc.wantAltPresent {
				if got.AltISTWindow == nil {
					t.Fatal("expected AltISTWindow to be populated")
				}
				if !got.AltISTWindow.Start.Equal(tc.wantAltStart) {
					t.Fatalf("AltISTWindow.Start = %s, want %s", got.AltISTWindow.Start, tc.wantAltStart)
				}
			} else if got.AltISTWindow != nil {
				t.Fatalf("expected nil AltISTWindow, got %+v", got.AltISTWindow)
			}
		})
	}
}

func TestGroupErrors(t *testing.T) {
	t.Parallel()

	ts := time.Date(2026, 12, 24, 20, 3, 0, 0, time.UTC)
	entries := []domain.LogEntry{
		{Timestamp: ts, Service: "checkout", Level: "ERROR", CorrelationID: "c-1", ErrorCode: "PAYMENT_WEBHOOK_TIMEOUT", Message: "payment webhook timed out"},
		{Timestamp: ts, Service: "checkout", Level: "ERROR", CorrelationID: "c-2", ErrorCode: "PAYMENT_WEBHOOK_TIMEOUT", Message: "payment webhook timed out"},
		{Timestamp: ts, Service: "checkout", Level: "ERROR", CorrelationID: "c-1", ErrorCode: "PAYMENT_WEBHOOK_TIMEOUT", Message: "payment webhook timed out"},
		{Timestamp: ts, Service: "checkout", Level: "ERROR", CorrelationID: "c-3", ErrorCode: "INVENTORY_CIRCUIT_OPEN", Message: "inventory circuit breaker open"},
	}

	groups := domain.GroupErrors(entries, 5)
	if len(groups) != 2 {
		t.Fatalf("len(groups) = %d, want 2", len(groups))
	}
	if groups[0].ErrorCode != "PAYMENT_WEBHOOK_TIMEOUT" || groups[0].Count != 3 {
		t.Fatalf("groups[0] = %+v, want PAYMENT_WEBHOOK_TIMEOUT count=3", groups[0])
	}
	if len(groups[0].SampleCorrelationIDs) != 2 {
		t.Fatalf("expected 2 deduplicated correlation IDs, got %v", groups[0].SampleCorrelationIDs)
	}
	if groups[1].ErrorCode != "INVENTORY_CIRCUIT_OPEN" || groups[1].Count != 1 {
		t.Fatalf("groups[1] = %+v, want INVENTORY_CIRCUIT_OPEN count=1", groups[1])
	}
}
