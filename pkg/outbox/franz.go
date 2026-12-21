package outbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// FranzBroker implements Broker using a franz-go *kgo.Client with synchronous
// broker acknowledgment via ProduceSync.
type FranzBroker struct {
	client *kgo.Client
}

// NewFranzBroker wraps an initialized *kgo.Client as a synchronous outbox Broker.
// Returns an error if client is nil.
func NewFranzBroker(client *kgo.Client) (*FranzBroker, error) {
	if client == nil {
		return nil, errors.New("outbox: franz-go client must not be nil")
	}
	return &FranzBroker{client: client}, nil
}

// Publish synchronously produces a Kafka record to topic with key, value, and headers,
// returning an error unless the broker acknowledges persistence.
func (b *FranzBroker) Publish(ctx context.Context, topic string, key, value []byte, headers []kgo.RecordHeader) error {
	rec := &kgo.Record{
		Topic:   topic,
		Key:     key,
		Value:   value,
		Headers: headers,
	}
	results := b.client.ProduceSync(ctx, rec)
	if err := results.FirstErr(); err != nil {
		return fmt.Errorf("outbox: kafka produce topic %q: %w", topic, err)
	}
	return nil
}
