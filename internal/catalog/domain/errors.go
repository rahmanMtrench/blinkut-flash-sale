// Package domain defines pure-Go entities, value objects, and invariants for the
// Blinkut Catalog CQRS read model with zero external infrastructure dependencies.
package domain

import "errors"

var (
	// ErrInvalidInput indicates a missing or malformed store/product identifier or event envelope.
	ErrInvalidInput = errors.New("catalog: invalid input")
	// ErrStoreNotFound indicates no projected products exist for the requested dark store.
	ErrStoreNotFound = errors.New("catalog: store not found")
)
