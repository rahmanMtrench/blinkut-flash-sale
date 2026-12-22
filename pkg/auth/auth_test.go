package auth_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
)

// TestJWTManager_SignAndVerify verifies HS256 JWT signing, sub extraction,
// expiration checks, and rejection of tampered or unsupported-algorithm tokens.
func TestJWTManager_SignAndVerify(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0).UTC()
	mgr := auth.NewJWTManager([]byte("super-secret-signing-key"), auth.WithJWTClock(func() time.Time { return now }))

	tokenStr, err := mgr.Sign("user-42", 15*time.Minute)
	if err != nil {
		t.Fatalf("Sign() unexpected error: %v", err)
	}

	claims, err := mgr.Verify(tokenStr)
	if err != nil {
		t.Fatalf("Verify() unexpected error: %v", err)
	}
	if claims.UserID != "user-42" {
		t.Fatalf("expected UserID user-42, got %q", claims.UserID)
	}

	if _, err := mgr.Sign("", time.Minute); err == nil {
		t.Fatal("expected error signing empty userID")
	}

	// Expired token test
	expiredMgr := auth.NewJWTManager([]byte("super-secret-signing-key"), auth.WithJWTClock(func() time.Time {
		return now.Add(20 * time.Minute)
	}))
	if _, err := expiredMgr.Verify(tokenStr); !errors.Is(err, auth.ErrTokenExpired) {
		t.Fatalf("expected ErrTokenExpired, got %v", err)
	}

	// Wrong key test
	otherMgr := auth.NewJWTManager([]byte("wrong-key"))
	if _, err := otherMgr.Verify(tokenStr); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for wrong secret, got %v", err)
	}

	// Unsigned alg=none test
	noneTok := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{
		Subject:   "attacker",
		ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour)),
	})
	noneStr, _ := noneTok.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if _, err := mgr.Verify(noneStr); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for alg=none, got %v", err)
	}
}

// TestJWTMiddleware verifies Authorization Bearer extraction and 401 rejection cases.
func TestJWTMiddleware(t *testing.T) {
	t.Parallel()

	mgr := auth.NewJWTManager([]byte("test-secret-key"))
	validTok, err := mgr.Sign("usr-99", time.Hour)
	if err != nil {
		t.Fatalf("Sign() failed: %v", err)
	}

	tests := []struct {
		name       string
		authHeader string
		wantStatus int
		wantUserID string
	}{
		{name: "valid bearer", authHeader: "Bearer " + validTok, wantStatus: http.StatusOK, wantUserID: "usr-99"},
		{name: "missing header", authHeader: "", wantStatus: http.StatusUnauthorized},
		{name: "wrong scheme", authHeader: "Basic abc", wantStatus: http.StatusUnauthorized},
		{name: "invalid jwt", authHeader: "Bearer not.a.jwt", wantStatus: http.StatusUnauthorized},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			handler := mgr.HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				uid, ok := auth.UserIDFromContext(r.Context())
				if !ok || uid != tc.wantUserID {
					t.Fatalf("expected userID %q, got (%q, %v)", tc.wantUserID, uid, ok)
				}
				w.WriteHeader(http.StatusOK)
			}))

			req := httptest.NewRequest(http.MethodPost, "/v1/orders", nil)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d", tc.wantStatus, rec.Code)
			}
		})
	}
}

// TestInternalAuth verifies X-Internal-Auth HMAC generation, verification, and middleware.
func TestInternalAuth(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_500, 0).UTC()
	ia := auth.NewInternalAuth([]byte("internal-mesh-secret"), 2*time.Minute)

	sig := ia.Sign("checkout", now)
	if err := ia.Verify(sig, now.Add(30*time.Second)); err != nil {
		t.Fatalf("Verify() unexpected error: %v", err)
	}
	if err := ia.Verify(sig, now.Add(5*time.Minute)); !errors.Is(err, auth.ErrSignatureExpired) {
		t.Fatalf("expected ErrSignatureExpired, got %v", err)
	}
	if err := ia.Verify("t=1700000500,s=checkout,v1=deadbeef", now); !errors.Is(err, auth.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}

	// Middleware check
	mw := ia.HTTPMiddleware(func() time.Time { return now })(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	okReq := httptest.NewRequest(http.MethodPost, "/internal/reserve", nil)
	okReq.Header.Set(auth.HeaderXInternalAuth, sig)
	okRec := httptest.NewRecorder()
	mw.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", okRec.Code)
	}

	badReq := httptest.NewRequest(http.MethodPost, "/internal/reserve", nil)
	badRec := httptest.NewRecorder()
	mw.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", badRec.Code)
	}
}

// TestWebhookAuth verifies exact payment webhook X-Signature contract:
// t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")> with default secret whsec_aiopen_r2_test.
func TestWebhookAuth(t *testing.T) {
	t.Parallel()

	if auth.DefaultWebhookSecret != "whsec_aiopen_r2_test" {
		t.Fatalf("unexpected DefaultWebhookSecret %q", auth.DefaultWebhookSecret)
	}

	ts := time.Unix(1_700_001_000, 0).UTC()
	body := []byte(`{"order_id":"ord_123","status":"paid"}`)
	wh := auth.NewWebhookAuth("", 5*time.Minute)

	sigHeader := wh.Sign(ts, body)

	// Independently compute expected HMAC-SHA256("<t>.<raw body>")
	mac := hmac.New(sha256.New, []byte("whsec_aiopen_r2_test"))
	mac.Write([]byte(fmt.Sprintf("%d.%s", ts.Unix(), body)))
	wantHeader := fmt.Sprintf("t=%d,v1=%s", ts.Unix(), hex.EncodeToString(mac.Sum(nil)))
	if sigHeader != wantHeader {
		t.Fatalf("Sign() = %q, want %q", sigHeader, wantHeader)
	}

	tests := []struct {
		name    string
		header  string
		payload []byte
		now     time.Time
		wantErr error
	}{
		{
			name:    "valid signature within drift",
			header:  sigHeader,
			payload: body,
			now:     ts.Add(2 * time.Minute),
		},
		{
			name:    "valid signature negative drift within tolerance",
			header:  sigHeader,
			payload: body,
			now:     ts.Add(-2 * time.Minute),
		},
		{
			name:    "tampered body",
			header:  sigHeader,
			payload: []byte(`{"order_id":"ord_123","status":"refunded"}`),
			now:     ts,
			wantErr: auth.ErrInvalidSignature,
		},
		{
			name:    "expired timestamp",
			header:  sigHeader,
			payload: body,
			now:     ts.Add(6 * time.Minute),
			wantErr: auth.ErrSignatureExpired,
		},
		{
			name:    "malformed header",
			header:  "v1=abc",
			payload: body,
			now:     ts,
			wantErr: auth.ErrMalformedSignature,
		},
		{
			name:    "invalid hex",
			header:  fmt.Sprintf("t=%d,v1=%s", ts.Unix(), strings.Repeat("z", 64)),
			payload: body,
			now:     ts,
			wantErr: auth.ErrInvalidSignature,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := wh.Verify(tc.header, tc.payload, tc.now)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestVerifyWebhookSignature(t *testing.T) {
	t.Parallel()

	body := []byte(`{"order_id":"ord-1","status":"succeeded"}`)
	sig := auth.NewWebhookAuth("", 5*time.Minute).Sign(time.Now().UTC(), body)

	if err := auth.VerifyWebhookSignature(body, sig, ""); err != nil {
		t.Fatalf("VerifyWebhookSignature(valid) error: %v", err)
	}
	if err := auth.VerifyWebhookSignature([]byte(`{"order_id":"tampered"}`), sig, ""); !errors.Is(err, auth.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature on tampered body, got %v", err)
	}
	if err := auth.VerifyWebhookSignature(body, sig, "wrong-secret"); !errors.Is(err, auth.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature on wrong secret, got %v", err)
	}
}
