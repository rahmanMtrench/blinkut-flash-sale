package llm_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/llm"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
)

func TestSynthesizer_DeterministicFallbackWithoutAPIKeys(t *testing.T) {
	t.Parallel()

	synth := llm.NewSynthesizer(llm.Config{})
	evidence := domain.DiagnosticEvidence{
		Question: "why did checkout errors spike at 20:03?",
		Service:  "checkout",
		TimeWindow: domain.TimeWindow{
			Start: time.Date(2026, 12, 24, 20, 1, 0, 0, time.UTC),
			End:   time.Date(2026, 12, 24, 20, 5, 0, 0, time.UTC),
		},
		Metrics: domain.MetricSnapshot{
			ErrorRateRPS:      15.2,
			ErrorCount:        60,
			P95LatencySeconds: 2.45,
		},
		TopErrors: []domain.ErrorGroup{
			{Key: "PAYMENT_WEBHOOK_TIMEOUT", ErrorCode: "PAYMENT_WEBHOOK_TIMEOUT", Message: "payment webhook timed out", Count: 42, Services: []string{"checkout"}, SampleCorrelationIDs: []string{"corr-pay-1"}},
			{Key: "INVENTORY_CIRCUIT_OPEN", ErrorCode: "INVENTORY_CIRCUIT_OPEN", Message: "inventory circuit breaker open", Count: 18, Services: []string{"checkout", "gateway"}, SampleCorrelationIDs: []string{"corr-cb-1"}},
		},
		SampleCorrelationIDs: []string{"corr-pay-1", "corr-cb-1"},
	}

	ans, err := synth.Synthesize(context.Background(), evidence.Question, evidence)
	if err != nil {
		t.Fatalf("Synthesize error: %v", err)
	}
	for _, want := range []string{"42", "18", "PAYMENT_WEBHOOK_TIMEOUT", "INVENTORY_CIRCUIT_OPEN", "corr-pay-1"} {
		if !strings.Contains(ans, want) {
			t.Fatalf("answer %q missing expected evidence token %q", ans, want)
		}
	}
}
