// Package domain defines pure Go entities, value objects, validation rules, and
// sentinel errors for the Blinkut Checkout Service. It has zero external dependencies.
package domain

import "errors"

var (
	// ErrInvalidInput indicates missing or malformed request parameters (e.g., blank IDs).
	ErrInvalidInput = errors.New("checkout: invalid input")

	// ErrMissingIdempotencyKey indicates the required Idempotency-Key header was omitted or blank.
	ErrMissingIdempotencyKey = errors.New("checkout: idempotency key is required")

	// ErrIdempotencyInProgress indicates another request with the same Idempotency-Key is currently executing.
	ErrIdempotencyInProgress = errors.New("checkout: request with idempotency key is already in progress")

	// ErrIdempotencyPayloadMismatch indicates the same Idempotency-Key was reused with a different request body.
	ErrIdempotencyPayloadMismatch = errors.New("checkout: idempotency key reused with different request payload")

	// ErrReservationNotFound indicates the referenced inventory reservation does not exist.
	ErrReservationNotFound = errors.New("checkout: reservation not found")

	// ErrReservationForbidden indicates the reservation belongs to a different user.
	ErrReservationForbidden = errors.New("checkout: reservation does not belong to user")

	// ErrReservationNotHeld indicates the reservation is not in an active HELD state or has expired.
	ErrReservationNotHeld = errors.New("checkout: reservation is not held")

	// ErrReservationExpired indicates the inventory reservation expired before confirmation.
	ErrReservationExpired = errors.New("checkout: reservation expired")

	// ErrReservationReleased indicates the inventory reservation was already released before confirmation.
	ErrReservationReleased = errors.New("checkout: reservation already released")

	// ErrAlreadyConfirmed indicates the inventory reservation was already confirmed and cannot be released.
	ErrAlreadyConfirmed = errors.New("checkout: reservation already confirmed")

	// ErrOrderNotFound indicates no checkout order exists for the requested ID.
	ErrOrderNotFound = errors.New("checkout: order not found")

	// ErrOrderForbidden indicates the requested order belongs to a different user.
	ErrOrderForbidden = errors.New("checkout: order does not belong to user")

	// ErrOrderAlreadyExists indicates a checkout order already exists for the reservation.
	ErrOrderAlreadyExists = errors.New("checkout: order already exists for reservation")

	// ErrInventoryUnavailable indicates a downstream failure or timeout querying the Inventory service.
	ErrInventoryUnavailable = errors.New("checkout: inventory service unavailable")
)
