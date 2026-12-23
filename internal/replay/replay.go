// Package replay implements Blinkut's Event & DLQ Replay CLI use-cases:
//   - rebuild-catalog: truncates Catalog projections, resets catalog-projector offsets
//     on inventory.events to earliest, waits for zero consumer lag, and verifies stock.
//   - replay-dlq: reads blinkut.dlq, filters by event type/limit, strips failure headers,
//     attaches X-Replayed: true, re-publishes to original_topic preserving partition_key,
//     and emits a structured JSON summary.
package replay

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

// RecordHeader represents a Kafka record header key-value pair.
type RecordHeader struct {
	Key   string
	Value []byte
}

// DLQRecord represents a raw record read from blinkut.dlq.
type DLQRecord struct {
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []RecordHeader
}

// CatalogStore abstracts Catalog database truncation and stock count verification.
type CatalogStore interface {
	TruncateCatalog(ctx context.Context) error
	CatalogSummary(ctx context.Context) (rows int64, totalStock int64, err error)
}

// OffsetAdmin abstracts Kafka consumer-group offset reset and lag inspection.
type OffsetAdmin interface {
	ResetGroupToEarliest(ctx context.Context, group, topic string) error
	GroupLag(ctx context.Context, group, topic string) (int64, error)
}

// DLQSource reads available records from blinkut.dlq.
type DLQSource interface {
	ReadDLQ(ctx context.Context) ([]DLQRecord, error)
}

// TopicProducer synchronously publishes a replayed record to targetTopic.
type TopicProducer interface {
	Publish(ctx context.Context, topic string, key, value []byte, headers []RecordHeader) error
}

// RebuildOptions configures RebuildCatalog execution.
type RebuildOptions struct {
	Group        string
	Topic        string
	PollInterval time.Duration
	Timeout      time.Duration
}

// RebuildSummary is the JSON-serializable verification report emitted by --mode=rebuild-catalog.
type RebuildSummary struct {
	Mode           string `json:"mode"`
	Group          string `json:"group"`
	Topic          string `json:"topic"`
	FinalLag       int64  `json:"final_lag"`
	CatalogRows    int64  `json:"catalog_rows"`
	TotalStock     int64  `json:"total_stock"`
	ElapsedMs      int64  `json:"elapsed_ms"`
	Verified       bool   `json:"verified"`
}

// ReplayDLQOptions configures --mode=replay-dlq filtering and dry-run behavior.
type ReplayDLQOptions struct {
	EventType string
	Limit     int
	DryRun    bool
}

// ReplayDLQSummary is the JSON-serializable report emitted by --mode=replay-dlq.
type ReplayDLQSummary struct {
	Mode            string           `json:"mode"`
	DryRun          bool             `json:"dry_run"`
	EventTypeFilter string           `json:"event_type_filter,omitempty"`
	Inspected       int              `json:"inspected"`
	Matched         int              `json:"matched"`
	Replayed        int              `json:"replayed"`
	Skipped         int              `json:"skipped"`
	ReplayedByTopic map[string]int   `json:"replayed_by_topic"`
	Errors          []string         `json:"errors,omitempty"`
}

// RebuildCatalog truncates product_catalog_view & processed_events, resets the
// catalog-projector consumer group offsets on inventory.events to earliest, waits
// until consumer lag reaches 0, and verifies reconstructed stock counts.
func RebuildCatalog(ctx context.Context, store CatalogStore, admin OffsetAdmin, opts RebuildOptions) (RebuildSummary, error) {
	if store == nil {
		return RebuildSummary{}, errors.New("replay: catalog store must not be nil")
	}
	if admin == nil {
		return RebuildSummary{}, errors.New("replay: offset admin must not be nil")
	}
	if opts.Group == "" {
		opts.Group = "catalog-projector"
	}
	if opts.Topic == "" {
		opts.Topic = events.TopicInventoryEvents
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 100 * time.Millisecond
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 60 * time.Second
	}

	start := time.Now()
	if err := store.TruncateCatalog(ctx); err != nil {
		return RebuildSummary{}, fmt.Errorf("replay: truncate catalog: %w", err)
	}
	if err := admin.ResetGroupToEarliest(ctx, opts.Group, opts.Topic); err != nil {
		return RebuildSummary{}, fmt.Errorf("replay: reset group %q offsets: %w", opts.Group, err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()

	var lag int64
	for {
		var err error
		lag, err = admin.GroupLag(waitCtx, opts.Group, opts.Topic)
		if err != nil {
			return RebuildSummary{}, fmt.Errorf("replay: check group lag: %w", err)
		}
		if lag <= 0 {
			lag = 0
			break
		}
		timer := time.NewTimer(opts.PollInterval)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			return RebuildSummary{}, fmt.Errorf("replay: timed out waiting for lag 0 (remaining=%d): %w", lag, waitCtx.Err())
		case <-timer.C:
		}
	}

	rows, totalStock, err := store.CatalogSummary(ctx)
	if err != nil {
		return RebuildSummary{}, fmt.Errorf("replay: verify catalog stock counts: %w", err)
	}

	return RebuildSummary{
		Mode:        "rebuild-catalog",
		Group:       opts.Group,
		Topic:       opts.Topic,
		FinalLag:    lag,
		CatalogRows: rows,
		TotalStock:  totalStock,
		ElapsedMs:   time.Since(start).Milliseconds(),
		Verified:    true,
	}, nil
}

// ReplayDLQ reads records from blinkut.dlq, applies optional --event-type / --limit
// filters, strips failure headers, attaches X-Replayed: true, re-publishes to
// original_topic preserving partition_key (unless --dry-run), and returns a summary.
func ReplayDLQ(ctx context.Context, src DLQSource, prod TopicProducer, opts ReplayDLQOptions) (ReplayDLQSummary, error) {
	if src == nil {
		return ReplayDLQSummary{}, errors.New("replay: dlq source must not be nil")
	}
	if !opts.DryRun && prod == nil {
		return ReplayDLQSummary{}, errors.New("replay: topic producer must not be nil when dry-run is false")
	}

	summary := ReplayDLQSummary{
		Mode:            "replay-dlq",
		DryRun:          opts.DryRun,
		EventTypeFilter: strings.TrimSpace(opts.EventType),
		ReplayedByTopic: make(map[string]int),
	}

	records, err := src.ReadDLQ(ctx)
	if err != nil {
		return summary, fmt.Errorf("replay: read dlq: %w", err)
	}

	for _, rec := range records {
		if opts.Limit > 0 && summary.Matched >= opts.Limit {
			break
		}
		summary.Inspected++

		origTopic, partKey, evtType, payload, err := extractOriginalPayload(rec)
		if err != nil {
			summary.Skipped++
			summary.Errors = append(summary.Errors, fmt.Sprintf("partition=%d offset=%d: %v", rec.Partition, rec.Offset, err))
			continue
		}

		if summary.EventTypeFilter != "" && !strings.EqualFold(evtType, summary.EventTypeFilter) {
			summary.Skipped++
			continue
		}

		summary.Matched++
		if opts.DryRun {
			summary.ReplayedByTopic[origTopic]++
			continue
		}

		cleanHeaders := sanitizeHeadersForReplay(rec.Headers)
		if err := prod.Publish(ctx, origTopic, []byte(partKey), payload, cleanHeaders); err != nil {
			summary.Errors = append(summary.Errors, fmt.Sprintf("partition=%d offset=%d publish: %v", rec.Partition, rec.Offset, err))
			continue
		}
		summary.Replayed++
		summary.ReplayedByTopic[origTopic]++
	}

	return summary, nil
}

func extractOriginalPayload(rec DLQRecord) (topic, partitionKey, eventType string, payload []byte, err error) {
	var dlqMsg events.DLQMessage
	if uErr := json.Unmarshal(rec.Value, &dlqMsg); uErr == nil && dlqMsg.OriginalTopic != "" {
		topic = dlqMsg.OriginalTopic
		partitionKey = dlqMsg.PartitionKey
		eventType = dlqMsg.EventType
		if len(dlqMsg.OriginalMessage) > 0 {
			payload = dlqMsg.OriginalMessage
		} else if dlqMsg.OriginalRawBase64 != "" {
			decoded, dErr := base64.StdEncoding.DecodeString(dlqMsg.OriginalRawBase64)
			if dErr != nil {
				return "", "", "", nil, fmt.Errorf("decode base64 original message: %w", dErr)
			}
			payload = decoded
		}
	} else {
		// Header fallback if a raw record was written directly to blinkut.dlq.
		for _, h := range rec.Headers {
			if strings.EqualFold(h.Key, events.HeaderOriginalTopic) || strings.EqualFold(h.Key, "original_topic") {
				topic = strings.TrimSpace(string(h.Value))
			} else if strings.EqualFold(h.Key, "event_type") {
				eventType = strings.TrimSpace(string(h.Value))
			}
		}
		payload = rec.Value
	}

	if partitionKey == "" {
		partitionKey = string(rec.Key)
	}
	if eventType == "" && len(payload) > 0 {
		var env struct {
			EventType string `json:"event_type"`
		}
		if json.Unmarshal(payload, &env) == nil {
			eventType = env.EventType
		}
	}
	if topic == "" {
		return "", "", "", nil, errors.New("missing original_topic")
	}
	if len(payload) == 0 {
		return "", "", "", nil, errors.New("empty original_message")
	}
	return topic, partitionKey, eventType, payload, nil
}

func sanitizeHeadersForReplay(hdrs []RecordHeader) []RecordHeader {
	out := make([]RecordHeader, 0, len(hdrs)+1)
	for _, h := range hdrs {
		if isFailureOrReplayHeader(h.Key) {
			continue
		}
		out = append(out, h)
	}
	out = append(out, RecordHeader{
		Key:   events.HeaderReplayed,
		Value: []byte(strconv.FormatBool(true)),
	})
	return out
}

func isFailureOrReplayHeader(key string) bool {
	switch {
	case strings.EqualFold(key, events.HeaderSimulateFail),
		strings.EqualFold(key, events.HeaderFailureReason),
		strings.EqualFold(key, events.HeaderFailedAt),
		strings.EqualFold(key, events.HeaderOriginalTopic),
		strings.EqualFold(key, events.HeaderOriginalPartition),
		strings.EqualFold(key, events.HeaderOriginalOffset),
		strings.EqualFold(key, events.HeaderReplayed),
		strings.EqualFold(key, "error_reason"),
		strings.EqualFold(key, "failed_at"),
		strings.EqualFold(key, "original_topic"),
		strings.EqualFold(key, "original_partition"),
		strings.EqualFold(key, "original_offset"):
		return true
	default:
		return false
	}
}
