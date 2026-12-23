// Package domain defines pure-Go notification jobs, checkout event parsing,
// and DLQ envelope construction for the Blinkut Notification Worker.
package domain

import (
	"encoding/json"
	"fmt"
	"strings"
)

const (
	// EventTypeOrderConfirmed triggers order confirmation SMS/Email notifications.
	EventTypeOrderConfirmed = "OrderConfirmed"
	// EventTypeOrderCancelled triggers order cancellation SMS/Email notifications.
	EventTypeOrderCancelled = "OrderCancelled"
)

// Channel represents a customer notification delivery medium.
type Channel string

const (
	// ChannelSMS dispatches a simulated SMS notification.
	ChannelSMS Channel = "SMS"
	// ChannelEmail dispatches a simulated Email notification.
	ChannelEmail Channel = "EMAIL"
)

// NotificationJob represents a parsed notification to be dispatched for a checkout event.
type NotificationJob struct {
	EventID       string
	EventType     string
	OrderID       string
	UserID        string
	StoreID       string
	ProductID     string
	Quantity      int
	Reason        string
	CorrelationID string
	Replayed      bool
}

// ParseCheckoutEvent decodes raw checkout.events JSON into (job, shouldNotify, err).
// Non-notification checkout events (OrderCreated, PaymentSucceeded, PaymentFailed) return
// (zero, false, nil) so the consumer advances offsets cleanly without erroring.
func ParseCheckoutEvent(raw []byte) (NotificationJob, bool, error) {
	var env struct {
		EventID       string          `json:"event_id"`
		EventType     string          `json:"event_type"`
		ProductID     string          `json:"product_id"`
		StoreID       string          `json:"store_id"`
		CorrelationID string          `json:"correlation_id"`
		Payload       json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return NotificationJob{}, false, fmt.Errorf("%w: decode envelope: %v", ErrInvalidEvent, err)
	}

	eventID := strings.TrimSpace(env.EventID)
	eventType := strings.TrimSpace(env.EventType)
	if eventID == "" || eventType == "" {
		return NotificationJob{}, false, fmt.Errorf("%w: event_id and event_type are required", ErrInvalidEvent)
	}

	switch eventType {
	case EventTypeOrderConfirmed:
		var p struct {
			OrderID   string `json:"order_id"`
			UserID    string `json:"user_id"`
			StoreID   string `json:"store_id"`
			ProductID string `json:"product_id"`
			Quantity  int    `json:"quantity"`
		}
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return NotificationJob{}, false, fmt.Errorf("%w: decode OrderConfirmed: %v", ErrInvalidEvent, err)
		}
		if strings.TrimSpace(p.OrderID) == "" || strings.TrimSpace(p.UserID) == "" {
			return NotificationJob{}, false, fmt.Errorf("%w: OrderConfirmed missing order_id or user_id", ErrInvalidEvent)
		}
		return NotificationJob{
			EventID:       eventID,
			EventType:     eventType,
			OrderID:       p.OrderID,
			UserID:        p.UserID,
			StoreID:       firstNonEmpty(p.StoreID, env.StoreID),
			ProductID:     firstNonEmpty(p.ProductID, env.ProductID),
			Quantity:      p.Quantity,
			CorrelationID: strings.TrimSpace(env.CorrelationID),
		}, true, nil

	case EventTypeOrderCancelled:
		var p struct {
			OrderID   string `json:"order_id"`
			UserID    string `json:"user_id"`
			StoreID   string `json:"store_id"`
			ProductID string `json:"product_id"`
			Reason    string `json:"reason"`
		}
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return NotificationJob{}, false, fmt.Errorf("%w: decode OrderCancelled: %v", ErrInvalidEvent, err)
		}
		if strings.TrimSpace(p.OrderID) == "" || strings.TrimSpace(p.UserID) == "" {
			return NotificationJob{}, false, fmt.Errorf("%w: OrderCancelled missing order_id or user_id", ErrInvalidEvent)
		}
		return NotificationJob{
			EventID:       eventID,
			EventType:     eventType,
			OrderID:       p.OrderID,
			UserID:        p.UserID,
			StoreID:       firstNonEmpty(p.StoreID, env.StoreID),
			ProductID:     firstNonEmpty(p.ProductID, env.ProductID),
			Reason:        p.Reason,
			CorrelationID: strings.TrimSpace(env.CorrelationID),
		}, true, nil

	default:
		return NotificationJob{}, false, nil
	}
}

func firstNonEmpty(a, b string) string {
	if trimmed := strings.TrimSpace(a); trimmed != "" {
		return trimmed
	}
	return strings.TrimSpace(b)
}
