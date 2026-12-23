// Package sender implements simulated SMS and Email notification dispatch
// with structured JSON logging and correlation_id propagation.
package sender

import (
	"context"
	"log/slog"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/domain"
)

// SimulatedSender logs simulated SMS and Email notifications for OrderConfirmed and OrderCancelled.
type SimulatedSender struct {
	log *slog.Logger
}

// NewSimulatedSender constructs a SimulatedSender using log (defaulting to slog.Default()).
func NewSimulatedSender(log *slog.Logger) *SimulatedSender {
	if log == nil {
		log = slog.Default()
	}
	return &SimulatedSender{log: log}
}

// Send dispatches simulated SMS and Email notifications with structured correlation attributes.
func (s *SimulatedSender) Send(ctx context.Context, job domain.NotificationJob) error {
	s.log.InfoContext(ctx, "dispatched customer notification",
		slog.String("channels", "SMS,EMAIL"),
		slog.String("event_id", job.EventID),
		slog.String("event_type", job.EventType),
		slog.String("order_id", job.OrderID),
		slog.String("user_id", job.UserID),
		slog.String("store_id", job.StoreID),
		slog.String("product_id", job.ProductID),
		slog.Int("quantity", job.Quantity),
		slog.String("reason", job.Reason),
		slog.Bool("replayed", job.Replayed),
	)
	return nil
}
