package httpx_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
)

// TestWriteJSONAndError verifies structured JSON responses and Retry-After headers.
func TestWriteJSONAndError(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	httpx.WriteJSON(rec, http.StatusCreated, map[string]string{"id": "res-1"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type, got %q", ct)
	}

	errRec := httptest.NewRecorder()
	httpx.WriteTooManyRequests(errRec, 3*time.Second, "spike protection active")
	if errRec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", errRec.Code)
	}
	if ra := errRec.Header().Get("Retry-After"); ra != "3" {
		t.Fatalf("expected Retry-After 3, got %q", ra)
	}
	var body httpx.ErrorResponse
	if err := json.Unmarshal(errRec.Body.Bytes(), &body); err != nil {
		t.Fatalf("failed to parse error body: %v", err)
	}
	if body.Error != "spike protection active" {
		t.Fatalf("unexpected error message %q", body.Error)
	}
}

// TestDecodeJSON verifies body size caps and strict JSON decoding.
func TestDecodeJSON(t *testing.T) {
	t.Parallel()

	type reqBody struct {
		ProductID string `json:"product_id"`
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"product_id":"p1"}`))
	var dst reqBody
	if err := httpx.DecodeJSON(rec, req, &dst, 1024); err != nil {
		t.Fatalf("unexpected decode error: %v", err)
	}
	if dst.ProductID != "p1" {
		t.Fatalf("expected p1, got %q", dst.ProductID)
	}

	// Exceed max bytes
	bigReq := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"product_id":"`+strings.Repeat("x", 64)+`"}`))
	if err := httpx.DecodeJSON(httptest.NewRecorder(), bigReq, &dst, 16); err == nil {
		t.Fatal("expected error for oversized body")
	}
}

// TestServerAndClientTimeouts verifies explicit non-zero I/O timeouts.
func TestServerAndClientTimeouts(t *testing.T) {
	t.Parallel()

	srv := httpx.NewServer(":0", http.NewServeMux())
	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 {
		t.Fatalf("server missing explicit timeouts: %+v", srv)
	}
	cli := httpx.NewClient(2 * time.Second)
	if cli.Timeout != 2*time.Second {
		t.Fatalf("expected 2s client timeout, got %v", cli.Timeout)
	}
}
