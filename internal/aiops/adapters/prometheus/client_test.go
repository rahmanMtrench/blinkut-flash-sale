package prometheus_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	promadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/prometheus"
)

func TestClient_QueryRangeAndInstant(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/query_range":
			if r.URL.Query().Get("query") == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{
				"status": "success",
				"data": {
					"resultType": "matrix",
					"result": [{
						"metric": {"service": "checkout", "route": "POST /api/checkout"},
						"values": [[1735070580, "12.5"], [1735070640, "4.0"]]
					}]
				}
			}`))
		case "/api/v1/query":
			_, _ = w.Write([]byte(`{
				"status": "success",
				"data": {
					"resultType": "vector",
					"result": [{
						"metric": {"downstream": "inventory"},
						"value": [1735070580, "1"]
					}]
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cli := promadapter.NewClient(srv.URL, 2*time.Second)
	start := time.Unix(1735070520, 0).UTC()
	end := time.Unix(1735070700, 0).UTC()

	series, err := cli.QueryRange(context.Background(), `sum(rate(http_request_errors_total[1m]))`, start, end, 15*time.Second)
	if err != nil {
		t.Fatalf("QueryRange error: %v", err)
	}
	if len(series) != 1 || len(series[0].Points) != 2 {
		t.Fatalf("unexpected QueryRange series: %+v", series)
	}
	if series[0].Points[0].Value != 12.5 {
		t.Fatalf("Points[0].Value = %v, want 12.5", series[0].Points[0].Value)
	}

	inst, err := cli.QueryInstant(context.Background(), `gateway_circuit_breaker_state`, end)
	if err != nil {
		t.Fatalf("QueryInstant error: %v", err)
	}
	if len(inst) != 1 || inst[0].Metric["downstream"] != "inventory" || inst[0].Points[0].Value != 1 {
		t.Fatalf("unexpected QueryInstant result: %+v", inst)
	}
}
