// Package ports defines outbound interface contracts for the Blinkut Notification
// Worker: idempotent deduplication, simulated SMS/Email delivery, and DLQ publishing.
package ports

import (
	"context"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/domain"
)

// RecordHeader represents a Kafka record header key-value pair.
type RecordHeader struct {
	Key   string
	Value []byte
}

// IncomingRecord represents a single Kafka message consumed from checkout.events.
type IncomingRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []RecordHeader
}

// DLQRecord represents a dead-lettered message produced to blinkut.dlq.
type DLQRecord struct {
	Topic   string
	Key     []byte
	Value   []byte
	Headers []RecordHeader
}

// Deduplicator enforces idempotent notification delivery keyed by notif:dedup:<event_id>.
type Deduplicator interface {
	// Acquire attempts to claim key for ttl (SET NX EX). Returns (true, nil) if claimed,
	// or (false, nil) if the event was already processed.
	Acquire(ctx context.Context, key string, ttl time.Duration) (bool, error)

	// Release deletes key so a failed delivery can be retried or replayed from DLQ.
	Release(ctx context.Context, key string) error
}

// Sender dispatches simulated SMS and Email notifications for a validated NotificationJob.
type Sender interface {
	Send(ctx context.Context, job domain.NotificationJob) error
}

// DLQProducer publishes terminally failed messages to blinkut.dlq.
type DLQProducer interface {
	PublishDLQ(ctx context.Context, rec DLQRecord) error
}
