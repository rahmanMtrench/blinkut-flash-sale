// Package kafka implements the Redpanda/Kafka consumer adapter for the Catalog
// projector, consuming inventory.events with manual offset commits strictly after DB commit.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/ports"
	kafkax "github.com/rahmanMtrench/blinkut-flash-sale/pkg/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Consumer polls inventory.events in consumer group catalog-projector and commits
// Kafka offsets only after Projector.HandleRecord's PostgreSQL transaction commits.
type Consumer struct {
	client    *kgo.Client
	projector *application.Projector
	log       *slog.Logger
}

// NewConsumer constructs a Catalog Kafka Consumer wrapping client and projector.
// client must be initialized with kgo.DisableAutoCommit().
func NewConsumer(client *kgo.Client, projector *application.Projector, log *slog.Logger) (*Consumer, error) {
	if client == nil {
		return nil, errors.New("kafka: kgo client must not be nil")
	}
	if projector == nil {
		return nil, errors.New("kafka: projector must not be nil")
	}
	if log == nil {
		log = slog.Default()
	}
	return &Consumer{
		client:    client,
		projector: projector,
		log:       log,
	}, nil
}

// Run polls Redpanda until ctx is canceled. Each fetched record is projected in order;
// CommitRecords is called only for records whose DB transactions succeeded.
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
				c.log.WarnContext(ctx, "catalog kafka fetch error",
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

		const maxBatchSize = 200
		var batchFailed bool
		for start := 0; start < len(rawRecs); start += maxBatchSize {
			if ctx.Err() != nil {
				return nil
			}
			end := start + maxBatchSize
			if end > len(rawRecs) {
				end = len(rawRecs)
			}
			chunk := rawRecs[start:end]
			inRecs := make([]ports.IncomingRecord, len(chunk))
			for i, rec := range chunk {
				inRecs[i] = toIncomingRecord(rec)
			}

			if err := c.projector.HandleBatch(ctx, inRecs); err != nil {
				batchFailed = true
				c.log.ErrorContext(ctx, "catalog batch projection failed; halting offset commit for retry",
					slog.Int("batch_size", len(chunk)),
					slog.String("error", err.Error()),
				)
				break
			}

			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			if err := c.client.CommitRecords(commitCtx, chunk...); err != nil {
				c.log.WarnContext(ctx, "catalog kafka commit records failed", slog.String("error", err.Error()))
			}
			cancel()
		}

		if batchFailed {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(150 * time.Millisecond):
			}
		}
	}
}

func toIncomingRecord(rec *kgo.Record) ports.IncomingRecord {
	hdrs := make([]ports.RecordHeader, len(rec.Headers))
	for i, h := range rec.Headers {
		hdrs[i] = ports.RecordHeader{
			Key:   h.Key,
			Value: h.Value,
		}
	}
	return ports.IncomingRecord{
		Topic:     rec.Topic,
		Partition: rec.Partition,
		Offset:    rec.Offset,
		Key:       rec.Key,
		Value:     rec.Value,
		Headers:   hdrs,
	}
}

// NewGroupClient creates a franz-go consumer client configured for manual offset commits
// on topic with consumer group groupID.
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
		return nil, fmt.Errorf("kafka: create catalog consumer: %w", err)
	}
	return client, nil
}
