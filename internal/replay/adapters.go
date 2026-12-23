package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// PgCatalogStore implements CatalogStore over catalog_db and optionally clears
// Redis catalog:store:* keys during rebuild-catalog.
type PgCatalogStore struct {
	pool  *pgxpool.Pool
	redis *goredis.Client
}

// NewPgCatalogStore constructs a PgCatalogStore bound to pool and optional redisClient.
func NewPgCatalogStore(pool *pgxpool.Pool, redisClient *goredis.Client) (*PgCatalogStore, error) {
	if pool == nil {
		return nil, errors.New("replay: pgxpool must not be nil")
	}
	return &PgCatalogStore{pool: pool, redis: redisClient}, nil
}

// TruncateCatalog truncates product_catalog_view and processed_events and flushes
// cached catalog:store:* keys from Redis if configured.
func (s *PgCatalogStore) TruncateCatalog(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, `TRUNCATE TABLE product_catalog_view, processed_events`); err != nil {
		return fmt.Errorf("truncate catalog tables: %w", err)
	}
	if s.redis != nil {
		var cursor uint64
		for {
			keys, next, err := s.redis.Scan(ctx, cursor, "catalog:store:*", 500).Result()
			if err != nil {
				break
			}
			if len(keys) > 0 {
				_ = s.redis.Del(ctx, keys...).Err()
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
	}
	return nil
}

// CatalogSummary returns the reconstructed row count and sum of available_stock.
func (s *PgCatalogStore) CatalogSummary(ctx context.Context) (int64, int64, error) {
	var rows, totalStock int64
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*), COALESCE(SUM(available_stock), 0)
		FROM product_catalog_view`).Scan(&rows, &totalStock); err != nil {
		return 0, 0, fmt.Errorf("query catalog summary: %w", err)
	}
	return rows, totalStock, nil
}

// FranzAdmin implements OffsetAdmin using franz-go's kadm.Client.
type FranzAdmin struct {
	adm *kadm.Client
}

// NewFranzAdmin constructs a FranzAdmin from brokers.
func NewFranzAdmin(brokers []string) (*FranzAdmin, func(), error) {
	cli, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, nil, fmt.Errorf("kafka admin client: %w", err)
	}
	return &FranzAdmin{adm: kadm.NewClient(cli)}, cli.Close, nil
}

// ResetGroupToEarliest resets all partition offsets for group on topic to their start offsets.
func (f *FranzAdmin) ResetGroupToEarliest(ctx context.Context, group, topic string) error {
	starts, err := f.adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return fmt.Errorf("list start offsets: %w", err)
	}
	offsets := make(kadm.Offsets)
	starts.Each(func(lo kadm.ListedOffset) {
		offsets.Add(kadm.Offset{
			Topic:     lo.Topic,
			Partition: lo.Partition,
			At:        lo.Offset,
		})
	})
	if len(offsets) == 0 {
		return nil
	}
	if _, err := f.adm.CommitOffsets(ctx, group, offsets); err != nil {
		return fmt.Errorf("commit earliest offsets: %w", err)
	}
	return nil
}

// GroupLag returns the total consumer lag for group on topic across all partitions.
func (f *FranzAdmin) GroupLag(ctx context.Context, group, topic string) (int64, error) {
	lags, err := f.adm.Lag(ctx, group)
	if err != nil {
		return 0, fmt.Errorf("describe lag: %w", err)
	}
	var total int64
	for _, gl := range lags {
		if gl.FetchErr != nil {
			return 0, gl.FetchErr
		}
		for _, pl := range gl.Lag.Sorted() {
			if pl.Topic == topic && pl.Lag > 0 {
				total += pl.Lag
			}
		}
	}
	return total, nil
}

// FranzDLQSource reads all currently available records from blinkut.dlq up to end offsets.
type FranzDLQSource struct {
	brokers []string
	topic   string
}

// NewFranzDLQSource constructs a FranzDLQSource targeting topic (defaulting to blinkut.dlq).
func NewFranzDLQSource(brokers []string, topic string) *FranzDLQSource {
	if topic == "" {
		topic = events.TopicDLQ
	}
	return &FranzDLQSource{brokers: brokers, topic: topic}
}

// ReadDLQ reads all records currently present in blinkut.dlq from earliest to end offsets.
func (s *FranzDLQSource) ReadDLQ(ctx context.Context) ([]DLQRecord, error) {
	admCli, err := kgo.NewClient(kgo.SeedBrokers(s.brokers...))
	if err != nil {
		return nil, fmt.Errorf("dlq admin client: %w", err)
	}
	defer admCli.Close()

	adm := kadm.NewClient(admCli)
	starts, err := adm.ListStartOffsets(ctx, s.topic)
	if err != nil {
		return nil, fmt.Errorf("list dlq start offsets: %w", err)
	}
	ends, err := adm.ListEndOffsets(ctx, s.topic)
	if err != nil {
		return nil, fmt.Errorf("list dlq end offsets: %w", err)
	}

	targetEnd := make(map[int32]int64)
	consumeOffsets := make(map[string]map[int32]kgo.Offset)
	consumeOffsets[s.topic] = make(map[int32]kgo.Offset)

	ends.Each(func(lo kadm.ListedOffset) {
		startLo, _ := starts.Lookup(lo.Topic, lo.Partition)
		if lo.Offset > startLo.Offset {
			targetEnd[lo.Partition] = lo.Offset
			consumeOffsets[s.topic][lo.Partition] = kgo.NewOffset().At(startLo.Offset)
		}
	})
	if len(targetEnd) == 0 {
		return nil, nil
	}

	consCli, err := kgo.NewClient(
		kgo.SeedBrokers(s.brokers...),
		kgo.ConsumePartitions(consumeOffsets),
	)
	if err != nil {
		return nil, fmt.Errorf("dlq consumer client: %w", err)
	}
	defer consCli.Close()

	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	var out []DLQRecord
	for len(targetEnd) > 0 {
		fetches := consCli.PollFetches(readCtx)
		if readCtx.Err() != nil {
			return out, readCtx.Err()
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			endOff, watching := targetEnd[rec.Partition]
			if !watching || rec.Offset >= endOff {
				return
			}
			hdrs := make([]RecordHeader, len(rec.Headers))
			for i, h := range rec.Headers {
				hdrs[i] = RecordHeader{Key: h.Key, Value: h.Value}
			}
			out = append(out, DLQRecord{
				Partition: rec.Partition,
				Offset:    rec.Offset,
				Key:       rec.Key,
				Value:     rec.Value,
				Headers:   hdrs,
			})
			if rec.Offset+1 >= endOff {
				delete(targetEnd, rec.Partition)
			}
		})
	}
	return out, nil
}

// FranzProducer implements TopicProducer via synchronous franz-go ProduceSync.
type FranzProducer struct {
	client *kgo.Client
}

// NewFranzProducer constructs a FranzProducer from brokers.
func NewFranzProducer(brokers []string) (*FranzProducer, func(), error) {
	cli, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("kafka replay producer: %w", err)
	}
	return &FranzProducer{client: cli}, cli.Close, nil
}

// Publish synchronously produces a record to topic preserving key and headers.
func (p *FranzProducer) Publish(ctx context.Context, topic string, key, value []byte, headers []RecordHeader) error {
	hdrs := make([]kgo.RecordHeader, len(headers))
	for i, h := range headers {
		hdrs[i] = kgo.RecordHeader{Key: h.Key, Value: h.Value}
	}
	rec := &kgo.Record{
		Topic:   topic,
		Key:     key,
		Value:   value,
		Headers: hdrs,
	}
	if err := p.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("produce replay record to %q: %w", topic, err)
	}
	return nil
}
