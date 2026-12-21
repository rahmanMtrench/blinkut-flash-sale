package domain_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
)

// TestUsersSpec_UnmarshalJSON verifies custom JSON decoding when users is supplied
// either as a positive integer count or as a slice of unique user IDs.
func TestUsersSpec_UnmarshalJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		rawJSON string
		wantIDs []string
		wantErr bool
	}{
		{
			name:    "integer count 3",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":3}`,
			wantIDs: []string{"eval-user-1", "eval-user-2", "eval-user-3"},
		},
		{
			name:    "integer count 50",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":5,"users":50}`,
		},
		{
			name:    "explicit user slice",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":["u1","u2"]}`,
			wantIDs: []string{"u1", "u2"},
		},
		{
			name:    "zero integer rejected",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":0}`,
			wantErr: true,
		},
		{
			name:    "negative integer rejected",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":-2}`,
			wantErr: true,
		},
		{
			name:    "fractional number rejected",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":2.5}`,
			wantErr: true,
		},
		{
			name:    "empty array rejected",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":[]}`,
			wantErr: true,
		},
		{
			name:    "blank element rejected",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":["u1","  "]}`,
			wantErr: true,
		},
		{
			name:    "duplicate user ids rejected",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":["u1","u1"]}`,
			wantErr: true,
		},
		{
			name:    "null rejected",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":null}`,
			wantErr: true,
		},
		{
			name:    "string rejected",
			rawJSON: `{"store_id":"store-1","product_id":"prod-1","stock":10,"users":"u1"}`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var req domain.EvalSetupRequest
			err := json.Unmarshal([]byte(tc.rawJSON), &req)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected unmarshal error for %s, got nil (%+v)", tc.rawJSON, req)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected unmarshal error: %v", err)
			}
			if tc.wantIDs != nil && !reflect.DeepEqual(req.Users.IDs, tc.wantIDs) {
				t.Fatalf("expected %v, got %v", tc.wantIDs, req.Users.IDs)
			}
			if tc.name == "integer count 50" {
				if len(req.Users.IDs) != 50 || req.Users.IDs[0] != "eval-user-1" || req.Users.IDs[49] != "eval-user-50" {
					t.Fatalf("unexpected generated 50 users: len=%d first=%q last=%q", len(req.Users.IDs), req.Users.IDs[0], req.Users.IDs[49])
				}
			}
		})
	}
}

// TestEvalSetupRequest_Validate verifies required fields and stock bounds.
func TestEvalSetupRequest_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		req     domain.EvalSetupRequest
		wantErr bool
	}{
		{
			name: "valid positive stock",
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     25,
				Users:     domain.UsersSpec{IDs: []string{"u1"}},
			},
		},
		{
			name: "valid zero stock",
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     0,
				Users:     domain.UsersSpec{IDs: []string{"u1"}},
			},
		},
		{
			name: "missing store_id",
			req: domain.EvalSetupRequest{
				ProductID: "prod-1",
				Stock:     5,
				Users:     domain.UsersSpec{IDs: []string{"u1"}},
			},
			wantErr: true,
		},
		{
			name: "missing product_id",
			req: domain.EvalSetupRequest{
				StoreID: "store-1",
				Stock:   5,
				Users:   domain.UsersSpec{IDs: []string{"u1"}},
			},
			wantErr: true,
		},
		{
			name: "negative stock",
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     -1,
				Users:     domain.UsersSpec{IDs: []string{"u1"}},
			},
			wantErr: true,
		},
		{
			name: "missing users",
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     5,
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.req.Validate()
			if tc.wantErr {
				if !errors.Is(err, domain.ErrInvalidEvalSetup) {
					t.Fatalf("expected ErrInvalidEvalSetup, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
