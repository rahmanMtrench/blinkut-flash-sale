// Package domain defines pure Go business entities, value objects, and domain
// errors for the Blinkut API Gateway. It has zero infrastructure or transport imports.
package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// maxEvalUsers bounds the number of synthetic users generated per setup call to prevent
// accidental memory exhaustion from malformed inputs.
const maxEvalUsers = 100_000

var (
	// ErrEvalHooksDisabled indicates evaluation setup hooks are disabled (ENABLE_EVAL_HOOKS != "true").
	ErrEvalHooksDisabled = errors.New("gateway: eval hooks are disabled")
	// ErrInvalidEvalSetup indicates an invalid eval setup payload or user specification.
	ErrInvalidEvalSetup = errors.New("gateway: invalid eval setup request")
	// ErrCatalogSyncTimeout indicates Catalog's read projection did not reflect seeded stock within the sync deadline.
	ErrCatalogSyncTimeout = errors.New("gateway: timed out waiting for catalog stock sync")
)

// UsersSpec represents the flexible "users" field in POST /api/eval/setup, accepting
// either a positive integer count (e.g., 50) or a non-empty array of unique user IDs.
type UsersSpec struct {
	IDs []string
}

// UnmarshalJSON decodes either an integer count N (producing "eval-user-1".."eval-user-N")
// or an explicit non-empty string slice of unique, non-blank user IDs.
func (u *UsersSpec) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("%w: users must be a positive integer or non-empty string array", ErrInvalidEvalSetup)
	}

	if trimmed[0] == '[' {
		var ids []string
		if err := json.Unmarshal(trimmed, &ids); err != nil {
			return fmt.Errorf("%w: invalid users array: %v", ErrInvalidEvalSetup, err)
		}
		if len(ids) == 0 {
			return fmt.Errorf("%w: users array must not be empty", ErrInvalidEvalSetup)
		}
		seen := make(map[string]struct{}, len(ids))
		cleaned := make([]string, len(ids))
		for i, raw := range ids {
			id := strings.TrimSpace(raw)
			if id == "" {
				return fmt.Errorf("%w: users[%d] must not be blank", ErrInvalidEvalSetup, i)
			}
			if _, dup := seen[id]; dup {
				return fmt.Errorf("%w: duplicate user id %q", ErrInvalidEvalSetup, id)
			}
			seen[id] = struct{}{}
			cleaned[i] = id
		}
		u.IDs = cleaned
		return nil
	}

	// Reject floats or booleans by decoding strictly into an integer only when JSON starts with digit or '-'.
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var num json.Number
	if err := dec.Decode(&num); err != nil {
		return fmt.Errorf("%w: users must be an integer or string array", ErrInvalidEvalSetup)
	}
	if strings.ContainsAny(num.String(), ".eE") {
		return fmt.Errorf("%w: users count must be an integer", ErrInvalidEvalSetup)
	}
	count, err := num.Int64()
	if err != nil || count <= 0 || count > maxEvalUsers {
		return fmt.Errorf("%w: users count must be in [1, %d]", ErrInvalidEvalSetup, maxEvalUsers)
	}

	generated := make([]string, int(count))
	for i := range int(count) {
		generated[i] = fmt.Sprintf("eval-user-%d", i+1)
	}
	u.IDs = generated
	return nil
}

// EvalSetupRequest represents the validated input for POST /api/eval/setup.
type EvalSetupRequest struct {
	StoreID   string    `json:"store_id"`
	ProductID string    `json:"product_id"`
	Stock     int       `json:"stock"`
	Users     UsersSpec `json:"users"`
}

// Validate enforces required identifiers, non-negative stock, and non-empty users.
func (r EvalSetupRequest) Validate() error {
	if strings.TrimSpace(r.StoreID) == "" {
		return fmt.Errorf("%w: store_id is required", ErrInvalidEvalSetup)
	}
	if strings.TrimSpace(r.ProductID) == "" {
		return fmt.Errorf("%w: product_id is required", ErrInvalidEvalSetup)
	}
	if r.Stock < 0 {
		return fmt.Errorf("%w: stock must be >= 0", ErrInvalidEvalSetup)
	}
	if len(r.Users.IDs) == 0 {
		return fmt.Errorf("%w: users must not be empty", ErrInvalidEvalSetup)
	}
	return nil
}

// EvalUserToken pairs an evaluation user ID with its signed Bearer JWT.
type EvalUserToken struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// EvalSetupResponse is the exact JSON payload returned by POST /api/eval/setup.
type EvalSetupResponse struct {
	Users []EvalUserToken `json:"users"`
}

// EvalStatsResponse aggregates authoritative Inventory, Checkout, and Catalog counts
// for a (store_id, product_id) pair during evaluation teardown.
type EvalStatsResponse struct {
	StoreID              string `json:"store_id"`
	ProductID            string `json:"product_id"`
	AvailableStock       int    `json:"available_stock"`
	ReservedStock        int    `json:"reserved_stock"`
	TotalStock           int    `json:"total_stock"`
	ConfirmedOrders      int    `json:"confirmed_orders"`
	FailedOrders         int    `json:"failed_orders"`
	CancelledOrders      int    `json:"cancelled_orders"`
	PaymentPendingOrders int    `json:"payment_pending_orders"`
	CatalogAvailableQty  int    `json:"catalog_available_qty"`
}
