package health_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/health"
	"go.uber.org/goleak"
)

func TestChecker_CheckAll(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer okSrv.Close()

	downSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer downSrv.Close()

	chk := health.NewChecker(map[string]string{
		"gateway":  okSrv.URL,
		"checkout": downSrv.URL,
	}, 500*time.Millisecond)

	res, err := chk.CheckAll(context.Background())
	if err != nil {
		t.Fatalf("CheckAll error: %v", err)
	}
	if len(res) != 2 {
		t.Fatalf("len(res) = %d, want 2", len(res))
	}
	byName := make(map[string]string)
	for _, s := range res {
		byName[s.Service] = s.Status
	}
	if byName["gateway"] != "up" {
		t.Fatalf("gateway status = %q, want up", byName["gateway"])
	}
	if byName["checkout"] != "down" {
		t.Fatalf("checkout status = %q, want down", byName["checkout"])
	}
}
