// Package domain defines pure-Go entities and sentinel errors for the Blinkut
// Notification Worker with zero external infrastructure dependencies.
package domain

import "errors"

var (
	// ErrInvalidEvent indicates a malformed checkout.events JSON envelope or missing required fields.
	ErrInvalidEvent = errors.New("notifier: invalid event")
	// ErrTransientDelivery indicates a retryable SMS/Email delivery failure.
	ErrTransientDelivery = errors.New("notifier: transient delivery failure")
	// ErrSimulatedPoisonPill indicates X-Simulate-Fail: true triggered a forced failure.
	ErrSimulatedPoisonPill = errors.New("notifier: simulated poison-pill failure (X-Simulate-Fail)")
)
