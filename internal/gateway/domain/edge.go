// Package domain defines pure Go entities, value objects, and domain
// errors for the Blinkut API Gateway. It has zero infrastructure or transport imports.
package domain

import (
	"errors"
	"time"
)

var (
	// ErrRateLimitExceeded indicates a user or IP exceeded the configured sliding-window limit.
	ErrRateLimitExceeded = errors.New("gateway: rate limit exceeded")
	// ErrWaitingRoomShed indicates the flash-sale waiting room queue is full or wait deadline expired.
	ErrWaitingRoomShed = errors.New("gateway: waiting room load shed")
	// ErrBulkheadFull indicates the downstream service concurrency bulkhead is saturated.
	ErrBulkheadFull = errors.New("gateway: downstream bulkhead saturated")
	// ErrCircuitOpen indicates the downstream service circuit breaker is currently OPEN.
	ErrCircuitOpen = errors.New("gateway: downstream circuit breaker open")
	// ErrUpstreamTimeout indicates the downstream service call exceeded its strict context timeout.
	ErrUpstreamTimeout = errors.New("gateway: downstream request timed out")
	// ErrUpstreamUnavailable indicates a downstream transport failure.
	ErrUpstreamUnavailable = errors.New("gateway: downstream service unavailable")
)

// RateLimitDecision captures the outcome of evaluating per-IP and per-user rate limits.
type RateLimitDecision struct {
	Allowed    bool
	RetryAfter time.Duration
	Scope      string
	Fallback   bool
}

// CircuitState represents the state of a per-service CircuitBreaker.
type CircuitState int

const (
	// StateClosed allows all requests through while monitoring consecutive failures.
	StateClosed CircuitState = iota
	// StateOpen rejects requests immediately until the cooldown expires.
	StateOpen
	// StateHalfOpen allows bounded probe requests to test downstream recovery.
	StateHalfOpen
)

// String returns the human-readable circuit breaker state name.
func (s CircuitState) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF_OPEN"
	default:
		return "UNKNOWN"
	}
}
