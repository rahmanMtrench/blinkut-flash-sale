// Package domain defines pure Go entities, value objects, state machines, and
// sentinel errors for the Blinkut Inventory service.
// It has zero infrastructure or transport imports.
package domain

import "errors"

var (
	// ErrOutOfStock indicates the requested store/product pair lacks sufficient available_stock.
	// HTTP adapters map this error to 409 Conflict.
	ErrOutOfStock = errors.New("inventory: insufficient available stock")

	// ErrReservationNotFound indicates no reservation row exists for the supplied reservation ID.
	// HTTP adapters map this error to 404 Not Found.
	ErrReservationNotFound = errors.New("inventory: reservation not found")

	// ErrReservationExpired indicates the reservation has already expired or passed its expires_at deadline.
	// HTTP adapters map this error to 409 Conflict.
	ErrReservationExpired = errors.New("inventory: reservation expired")

	// ErrReservationReleased indicates the reservation was previously released and cannot be confirmed.
	// HTTP adapters map this error to 409 Conflict.
	ErrReservationReleased = errors.New("inventory: reservation already released")

	// ErrAlreadyConfirmed indicates the reservation is already confirmed and cannot be released.
	// HTTP adapters map this error to 409 Conflict.
	ErrAlreadyConfirmed = errors.New("inventory: reservation already confirmed")

	// ErrInvalidInput indicates a caller-supplied identifier, quantity, stock, or TTL violated domain constraints.
	// HTTP adapters map this error to 400 Bad Request.
	ErrInvalidInput = errors.New("inventory: invalid input")
)
