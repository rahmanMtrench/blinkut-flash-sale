// Package auth provides stateless JWT HS256 authentication, service-to-service
// internal HMAC authentication, and payment webhook HMAC-SHA256 signature verification.
package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	// HeaderAuthorization is the standard HTTP Bearer token header.
	HeaderAuthorization = "Authorization"
	// HeaderXInternalAuth carries HMAC credentials for internal service-to-service calls.
	HeaderXInternalAuth = "X-Internal-Auth"
	// HeaderXSignature carries timestamped HMAC-SHA256 signatures on payment webhooks.
	HeaderXSignature = "X-Signature"
	// DefaultWebhookSecret is the default test webhook HMAC secret per evaluation contract.
	DefaultWebhookSecret = "whsec_aiopen_r2_test"
	// defaultMaxDrift bounds acceptable clock skew when verifying HMAC timestamps.
	defaultMaxDrift = 5 * time.Minute
)

var (
	// ErrInvalidToken indicates a malformed, untrusted, or invalid-algorithm JWT.
	ErrInvalidToken = errors.New("auth: invalid token")
	// ErrTokenExpired indicates a JWT whose exp claim is in the past.
	ErrTokenExpired = errors.New("auth: token expired")
	// ErrEmptySubject indicates an attempt to sign a JWT with an empty user ID.
	ErrEmptySubject = errors.New("auth: user ID must not be empty")
	// ErrMalformedSignature indicates an X-Signature or X-Internal-Auth header failed parsing.
	ErrMalformedSignature = errors.New("auth: malformed signature header")
	// ErrInvalidSignature indicates a constant-time HMAC verification mismatch.
	ErrInvalidSignature = errors.New("auth: invalid signature")
	// ErrSignatureExpired indicates a signed timestamp exceeded the configured drift window.
	ErrSignatureExpired = errors.New("auth: signature timestamp outside allowed drift")
)

// userIDCtxKey prevents context key collisions for authenticated user IDs.
type userIDCtxKey struct{}

// Claims represents validated JWT claims extracted from a Bearer token.
type Claims struct {
	UserID    string
	IssuedAt  time.Time
	ExpiresAt time.Time
}

// JWTOption customizes JWTManager configuration.
type JWTOption func(*JWTManager)

// WithJWTClock overrides the wall-clock source used for token signing and expiry validation.
func WithJWTClock(now func() time.Time) JWTOption {
	return func(m *JWTManager) {
		if now != nil {
			m.now = now
		}
	}
}

// JWTManager signs and verifies stateless HS256 JWT tokens extracting sub as user_id.
// It is safe for concurrent use once constructed.
type JWTManager struct {
	secret []byte
	now    func() time.Time
}

// NewJWTManager constructs a JWTManager using the provided HMAC secret and optional settings.
func NewJWTManager(secret []byte, opts ...JWTOption) *JWTManager {
	keyCopy := append([]byte(nil), secret...)
	m := &JWTManager{
		secret: keyCopy,
		now:    time.Now,
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// Sign issues a compact HS256 JWT with sub set to userID and exp set to now + ttl.
// Returns ErrEmptySubject if userID is blank or an error if ttl <= 0.
func (m *JWTManager) Sign(userID string, ttl time.Duration) (string, error) {
	if strings.TrimSpace(userID) == "" {
		return "", ErrEmptySubject
	}
	if ttl <= 0 {
		return "", errors.New("auth: ttl must be positive")
	}
	now := m.now().UTC()
	claims := jwt.RegisteredClaims{
		Subject:   userID,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return tok.SignedString(m.secret)
}

// Verify validates a compact HS256 JWT string and returns its parsed Claims.
// Returns ErrTokenExpired when expired, or ErrInvalidToken on signature, algorithm,
// or missing subject failures.
func (m *JWTManager) Verify(tokenStr string) (Claims, error) {
	var reg jwt.RegisteredClaims
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithTimeFunc(m.now),
	)
	tok, err := parser.ParseWithClaims(tokenStr, &reg, func(t *jwt.Token) (any, error) {
		return m.secret, nil
	})
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return Claims{}, ErrTokenExpired
		}
		return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	if !tok.Valid || strings.TrimSpace(reg.Subject) == "" {
		return Claims{}, ErrInvalidToken
	}
	var iat, exp time.Time
	if reg.IssuedAt != nil {
		iat = reg.IssuedAt.Time
	}
	if reg.ExpiresAt != nil {
		exp = reg.ExpiresAt.Time
	}
	return Claims{
		UserID:    reg.Subject,
		IssuedAt:  iat,
		ExpiresAt: exp,
	}, nil
}

// HTTPMiddleware validates Authorization: Bearer <token>, injects user_id into context,
// and returns 401 Unauthorized on missing or invalid credentials.
func (m *JWTManager) HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get(HeaderAuthorization)
		const prefix = "Bearer "
		if !strings.HasPrefix(raw, prefix) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		tokenStr := strings.TrimSpace(strings.TrimPrefix(raw, prefix))
		if tokenStr == "" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		claims, err := m.Verify(tokenStr)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		ctx := ContextWithUserID(r.Context(), claims.UserID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// ContextWithUserID attaches an authenticated user ID to ctx.
func ContextWithUserID(ctx context.Context, userID string) context.Context {
	return context.WithValue(ctx, userIDCtxKey{}, userID)
}

// UserIDFromContext retrieves the authenticated user ID from ctx, if present.
func UserIDFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	id, ok := ctx.Value(userIDCtxKey{}).(string)
	return id, ok && id != ""
}

// InternalAuth signs and verifies X-Internal-Auth HMAC-SHA256 headers between services.
// Header format: "t=<unix>,s=<caller_service>,v1=<hex HMAC-SHA256(secret, '<t>.<s>')>".
type InternalAuth struct {
	secret   []byte
	maxDrift time.Duration
}

// NewInternalAuth creates an InternalAuth verifier/signer with a bounded clock drift.
// If maxDrift <= 0, it defaults to 5 minutes.
func NewInternalAuth(secret []byte, maxDrift time.Duration) *InternalAuth {
	if maxDrift <= 0 {
		maxDrift = defaultMaxDrift
	}
	return &InternalAuth{
		secret:   append([]byte(nil), secret...),
		maxDrift: maxDrift,
	}
}

// Sign builds an X-Internal-Auth header value for callerService at timestamp ts.
func (a *InternalAuth) Sign(callerService string, ts time.Time) string {
	unix := ts.UTC().Unix()
	sig := computeHMAC(a.secret, fmt.Sprintf("%d.%s", unix, callerService))
	return fmt.Sprintf("t=%d,s=%s,v1=%s", unix, callerService, sig)
}

// Verify validates an X-Internal-Auth header against now using constant-time comparison.
// Returns ErrMalformedSignature, ErrSignatureExpired, or ErrInvalidSignature on failure.
func (a *InternalAuth) Verify(header string, now time.Time) error {
	parts := parseKVHeader(header)
	tsRaw, okT := parts["t"]
	svc, okS := parts["s"]
	sigHex, okV := parts["v1"]
	if !okT || !okS || !okV || svc == "" {
		return ErrMalformedSignature
	}
	unix, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return ErrMalformedSignature
	}
	if err := checkDrift(unix, now, a.maxDrift); err != nil {
		return err
	}
	expectedHex := computeHMAC(a.secret, fmt.Sprintf("%d.%s", unix, svc))
	return verifyHexMAC(sigHex, expectedHex)
}

// HTTPMiddleware rejects requests without a valid X-Internal-Auth header with 401 Unauthorized.
// If nowFn is nil, time.Now is used.
func (a *InternalAuth) HTTPMiddleware(nowFn func() time.Time) func(http.Handler) http.Handler {
	if nowFn == nil {
		nowFn = time.Now
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := a.Verify(r.Header.Get(HeaderXInternalAuth), nowFn()); err != nil {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// WebhookAuth signs and verifies payment webhook payloads using the X-Signature contract:
// "t=<unix>,v1=<hex HMAC-SHA256(secret, '<t>.<raw body>')>".
type WebhookAuth struct {
	secret   []byte
	maxDrift time.Duration
}

// NewWebhookAuth creates a WebhookAuth instance. If secret is empty, DefaultWebhookSecret
// ("whsec_aiopen_r2_test") is used. If maxDrift <= 0, 5 minutes is used.
func NewWebhookAuth(secret string, maxDrift time.Duration) *WebhookAuth {
	if secret == "" {
		secret = DefaultWebhookSecret
	}
	if maxDrift <= 0 {
		maxDrift = defaultMaxDrift
	}
	return &WebhookAuth{
		secret:   []byte(secret),
		maxDrift: maxDrift,
	}
}

// Sign computes the X-Signature header for rawBody at timestamp ts.
func (w *WebhookAuth) Sign(ts time.Time, rawBody []byte) string {
	unix := ts.UTC().Unix()
	mac := hmac.New(sha256.New, w.secret)
	mac.Write([]byte(strconv.FormatInt(unix, 10)))
	mac.Write([]byte{'.'})
	mac.Write(rawBody)
	return fmt.Sprintf("t=%d,v1=%s", unix, hex.EncodeToString(mac.Sum(nil)))
}

// VerifyWebhookSignature validates an X-Signature header against rawBody and secret
// using the default 5-minute clock drift window. If secret is empty, DefaultWebhookSecret is used.
func VerifyWebhookSignature(rawBody []byte, sigHeader, secret string) error {
	return NewWebhookAuth(secret, defaultMaxDrift).Verify(sigHeader, rawBody, time.Now())
}

// Verify validates signatureHeader against rawBody and current time now using
// constant-time comparison and bounded timestamp drift.
func (w *WebhookAuth) Verify(signatureHeader string, rawBody []byte, now time.Time) error {
	parts := parseKVHeader(signatureHeader)
	tsRaw, okT := parts["t"]
	sigHex, okV := parts["v1"]
	if !okT || !okV {
		return ErrMalformedSignature
	}
	unix, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return ErrMalformedSignature
	}
	if err := checkDrift(unix, now, w.maxDrift); err != nil {
		return err
	}
	mac := hmac.New(sha256.New, w.secret)
	mac.Write([]byte(strconv.FormatInt(unix, 10)))
	mac.Write([]byte{'.'})
	mac.Write(rawBody)
	expectedHex := hex.EncodeToString(mac.Sum(nil))
	return verifyHexMAC(sigHex, expectedHex)
}

// computeHMAC returns the lowercase hex-encoded HMAC-SHA256 digest of msg under secret.
func computeHMAC(secret []byte, msg string) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(msg))
	return hex.EncodeToString(mac.Sum(nil))
}

// verifyHexMAC decodes both hex strings and compares them in constant time.
func verifyHexMAC(gotHex, wantHex string) error {
	gotBytes, err := hex.DecodeString(gotHex)
	if err != nil {
		return ErrInvalidSignature
	}
	wantBytes, err := hex.DecodeString(wantHex)
	if err != nil {
		return ErrInvalidSignature
	}
	if !hmac.Equal(gotBytes, wantBytes) {
		return ErrInvalidSignature
	}
	return nil
}

// checkDrift verifies abs(now - signedUnix) does not exceed maxDrift.
func checkDrift(signedUnix int64, now time.Time, maxDrift time.Duration) error {
	signedTime := time.Unix(signedUnix, 0).UTC()
	diff := now.UTC().Sub(signedTime)
	if diff < 0 {
		diff = -diff
	}
	if diff > maxDrift {
		return ErrSignatureExpired
	}
	return nil
}

// parseKVHeader parses comma-separated key=value pairs from signature headers.
func parseKVHeader(header string) map[string]string {
	out := make(map[string]string)
	for _, segment := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(segment), "=")
		if !ok {
			continue
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out
}
