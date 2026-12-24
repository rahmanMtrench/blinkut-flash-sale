// Package kafka implements the Redpanda/Kafka consumer for checkout.events and
// synchronous DLQ producer for blinkut.dlq.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/ports"
	kafkax "github.com/rahmanMtrench/blinkut-flash-sale/pkg/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

// DLQProducer implements ports.DLQProducer using a synchronous franz-go *kgo.Client.
type DLQProducer struct {
	client *kgo.Client
}

// NewDLQProducer wraps client as a synchronous DLQProducer.
func NewDLQProducer(client *kgo.Client) (*DLQProducer, error) {
	if client == nil {
		return nil, errors.New("kafka: producer client must not be nil")
	}
	return &DLQProducer{client: client}, nil
}

// PublishDLQ synchronously produces rec to blinkut.dlq.
func (p *DLQProducer) PublishDLQ(ctx context.Context, rec ports.DLQRecord) error {
	hdrs := make([]kgo.RecordHeader, len(rec.Headers))
	for i, h := range rec.Headers {
		hdrs[i] = kgo.RecordHeader{Key: h.Key, Value: h.Value}
	}
	kRec := &kgo.Record{
		Topic:   rec.Topic,
		Key:     rec.Key,
		Value:   rec.Value,
		Headers: hdrs,
	}
	if err := p.client.ProduceSync(ctx, kRec).FirstErr(); err != nil {
		return fmt.Errorf("kafka: produce dlq %q: %w", rec.Topic, err)
	}
	return nil
}

// Consumer polls checkout.events, dispatches batches to WorkerPool, and commits offsets
// only after all records in the batch have been delivered, skipped, or routed to blinkut.dlq.
type Consumer struct {
	client *kgo.Client
	pool   *application.WorkerPool
	log    *slog.Logger
}

// NewConsumer constructs a Notifier Kafka Consumer.
func NewConsumer(client *kgo.Client, pool *application.WorkerPool, log *slog.Logger) (*Consumer, error) {
	if client == nil {
		return nil, errors.New("kafka: consumer client must not be nil")
	}
	if pool == nil {
		return nil, errors.New("kafka: worker pool must not be nil")
	}
	if log == nil {
		log = slog.Default()
	}
	return &Consumer{client: client, pool: pool, log: log}, nil
}

// Run polls checkout.events until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}

		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				c.log.WarnContext(ctx, "notifier kafka fetch error",
					slog.String("topic", fe.Topic),
					slog.Int("partition", int(fe.Partition)),
					slog.String("error", fe.Err.Error()),
				)
			}
		}

		rawRecs := fetches.Records()
		if len(rawRecs) == 0 {
			continue
		}

		inRecs := make([]ports.IncomingRecord, len(rawRecs))
		for i, rec := range rawRecs {
			hdrs := make([]ports.RecordHeader, len(rec.Headers))
			for j, h := range rec.Headers {
				hdrs[j] = ports.RecordHeader{Key: h.Key, Value: h.Value}
			}
			inRecs[i] = ports.IncomingRecord{
				Topic:     rec.Topic,
				Partition: rec.Partition,
				Offset:    rec.Offset,
				Key:       rec.Key,
				Value:     rec.Value,
				Headers:   hdrs,
			}
		}

		if err := c.pool.ProcessBatch(ctx, inRecs); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.log.ErrorContext(ctx, "notifier batch failed; skipping offset commit", slog.String("error", err.Error()))
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(150 * time.Millisecond):
			}
			continue
		}

		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if err := c.client.CommitRecords(commitCtx, rawRecs...); err != nil {
			c.log.WarnContext(ctx, "notifier commit records failed", slog.String("error", err.Error()))
		}
		cancel()
	}
}

// NewGroupClient creates a franz-go consumer client for groupID on topic with manual commits.
func NewGroupClient(brokers []string, groupID, topic string) (*kgo.Client, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka: brokers must not be empty")
	}
	client, err := kafkax.NewClient(
		brokers,
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: create notifier consumer: %w", err)
	}
	return client, nil
}
