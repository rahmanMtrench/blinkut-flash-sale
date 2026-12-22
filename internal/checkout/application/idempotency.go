// Package application implements Blinkut Checkout Service use-cases, including
// the atomic Idempotency Guard and Checkout Saga Orchestrator.
package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
)

const (
	defaultIdempotencyTTL = 24 * time.Hour
	idempotencyCleanupTTL = 3 * time.Second
)

// IdempotencyResponse represents the HTTP status code and JSON body captured or replayed
// by IdempotencyGuard.
type IdempotencyResponse struct {
	StatusCode int
	Body       []byte
	Replayed   bool
}

// IdempotencyGuard enforces exactly-once checkout execution per Idempotency-Key using
// atomic lock acquisition, SHA-256 request-hash verification, and crash-safe lock release.
// Safe for concurrent use across goroutines.
type IdempotencyGuard struct {
	store ports.IdempotencyStore
	ttl   time.Duration
}

// NewIdempotencyGuard constructs an IdempotencyGuard backed by store with key TTL ttl
// (defaulting to 24 hours if ttl <= 0). Returns an error if store is nil.
func NewIdempotencyGuard(store ports.IdempotencyStore, ttl time.Duration) (*IdempotencyGuard, error) {
	if store == nil {
		return nil, errors.New("checkout: idempotency store must not be nil")
	}
	if ttl <= 0 {
		ttl = defaultIdempotencyTTL
	}
	return &IdempotencyGuard{
		store: store,
		ttl:   ttl,
	}, nil
}

// ComputeRequestHash computes the deterministic SHA-256 hex digest of "<userID>:<canonicalBody>".
func ComputeRequestHash(userID string, canonicalBody []byte) string {
	sum := sha256.New()
	sum.Write([]byte(userID))
	sum.Write([]byte{':'})
	sum.Write(canonicalBody)
	return hex.EncodeToString(sum.Sum(nil))
}

// CanonicalizeJSON normalizes raw JSON by stripping insignificant whitespace and sorting
// object keys deterministically so semantically identical payloads produce identical hashes.
func CanonicalizeJSON(raw []byte) ([]byte, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty request body", domain.ErrInvalidInput)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("%w: invalid json body: %v", domain.ErrInvalidInput, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("%w: trailing json data", domain.ErrInvalidInput)
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("%w: canonicalize json: %v", domain.ErrInvalidInput, err)
	}
	return canonical, nil
}

// Execute runs fn at most once for (userID, key, rawBody):
//   - Returns domain.ErrMissingIdempotencyKey if key is blank.
//   - Canonicalizes rawBody and computes request_hash = sha256(userID + ":" + canonicalBody).
//   - Atomically inserts an IN_PROGRESS row; on conflict:
//   - COMPLETED with matching hash -> replays stored StatusCode and Body.
//   - COMPLETED with different hash -> returns domain.ErrIdempotencyPayloadMismatch (422).
//   - IN_PROGRESS -> returns domain.ErrIdempotencyInProgress (409 + Retry-After: 1).
//   - If fn returns an error or panics prior to completion, the IN_PROGRESS lock is deleted
//     so the client can safely retry with the same Idempotency-Key.
func (g *IdempotencyGuard) Execute(
	ctx context.Context,
	userID string,
	key string,
	rawBody []byte,
	fn func(context.Context) (IdempotencyResponse, error),
) (IdempotencyResponse, error) {
	if strings.TrimSpace(key) == "" {
		return IdempotencyResponse{}, domain.ErrMissingIdempotencyKey
	}
	if fn == nil {
		return IdempotencyResponse{}, errors.New("checkout: idempotency callback must not be nil")
	}

	canonical, err := CanonicalizeJSON(rawBody)
	if err != nil {
		return IdempotencyResponse{}, err
	}
	reqHash := ComputeRequestHash(userID, canonical)

	acquired, existing, err := g.store.Acquire(ctx, key, reqHash, g.ttl)
	if err != nil {
		return IdempotencyResponse{}, fmt.Errorf("checkout: acquire idempotency key: %w", err)
	}
	if !acquired {
		switch existing.Status {
		case domain.IdempotencyInProgress:
			return IdempotencyResponse{}, domain.ErrIdempotencyInProgress
		case domain.IdempotencyCompleted:
			if existing.RequestHash != reqHash {
				return IdempotencyResponse{}, domain.ErrIdempotencyPayloadMismatch
			}
			return IdempotencyResponse{
				StatusCode: existing.ResponseStatus,
				Body:       existing.ResponseBody,
				Replayed:   true,
			}, nil
		default:
			return IdempotencyResponse{}, fmt.Errorf("checkout: unexpected idempotency status %q", existing.Status)
		}
	}

	completed := false
	defer func() {
		if r := recover(); r != nil {
			if !completed {
				g.releaseLock(ctx, key)
			}
			panic(r)
		}
		if !completed {
			g.releaseLock(ctx, key)
		}
	}()

	resp, err := fn(ctx)
	if err != nil {
		return IdempotencyResponse{}, err
	}

	// Use WithoutCancel so a client disconnect right after commit still persists COMPLETED.
	compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), idempotencyCleanupTTL)
	defer cancel()
	if err := g.store.Complete(compCtx, key, resp.StatusCode, resp.Body); err != nil {
		return IdempotencyResponse{}, fmt.Errorf("checkout: complete idempotency key: %w", err)
	}
	completed = true
	return resp, nil
}

// releaseLock deletes an IN_PROGRESS lock using a detached bounded context so cleanup
// succeeds even when the caller's request context was canceled.
func (g *IdempotencyGuard) releaseLock(ctx context.Context, key string) {
	relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), idempotencyCleanupTTL)
	defer cancel()
	_ = g.store.Release(relCtx, key)
}
