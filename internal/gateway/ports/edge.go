package ports

import (
	"context"
	"net/http"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
)

// RateLimiter evaluates evaluator-safe per-user and per-IP rate limits.
type RateLimiter interface {
	Allow(ctx context.Context, userID, clientIP string) (domain.RateLimitDecision, error)
}

// WaitingRoom bounds concurrent flash-sale reservation requests per product using
// an active semaphore and a bounded FIFO wait queue.
type WaitingRoom interface {
	Acquire(ctx context.Context, productID string) (release func(), err error)
}

// UpstreamProxy forwards an HTTP request through a per-service bulkhead, circuit breaker,
// and strict timeout.
type UpstreamProxy interface {
	Forward(ctx context.Context, req *http.Request) (*http.Response, error)
}
