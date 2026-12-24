// Package main is the entrypoint for the Blinkut Replay CLI utility.
// It supports --mode=rebuild-catalog and --mode=replay-dlq.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/replay"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/redisx"
	goredis "github.com/redis/go-redis/v9"
)

func main() {
	mode := flag.String("mode", "", "Replay mode: rebuild-catalog or replay-dlq")
	eventType := flag.String("event-type", "", "Optional event_type filter for replay-dlq")
	limit := flag.Int("limit", 0, "Maximum number of matching DLQ messages to replay (0 = unlimited)")
	dryRun := flag.Bool("dry-run", false, "Inspect matching DLQ messages without publishing")
	timeout := flag.Duration("timeout", 60*time.Second, "Timeout for rebuild-catalog lag convergence")
	brokersCSV := flag.String("brokers", envOrDefault("KAFKA_BROKERS", "localhost:9092"), "Comma-separated Kafka/Redpanda brokers")
	group := flag.String("group", envOrDefault("CATALOG_GROUP_ID", "catalog-projector"), "Consumer group for rebuild-catalog")
	catalogDB := flag.String("catalog-db-url", envOrDefault("CATALOG_DB_URL", "postgres://blinkut:blinkut_secret@localhost:5432/catalog_db?sslmode=disable"), "PostgreSQL URL for catalog_db")
	redisAddr := flag.String("redis-addr", envOrDefault("REDIS_URL", envOrDefault("REDIS_ADDR", "localhost:6379")), "Redis address or URL for cache invalidation")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout+10*time.Second)
	defer cancel()

	brokers := splitCSV(*brokersCSV)

	switch *mode {
	case "rebuild-catalog":
		pool, err := pgxpool.New(ctx, *catalogDB)
		exitIfErr(err)
		defer pool.Close()

		var redisCli *goredis.Client
		if *redisAddr != "" {
			redisOpts, err := redisx.ParseOptions(*redisAddr, 2*time.Second, 500*time.Millisecond, 500*time.Millisecond)
			exitIfErr(err)
			redisCli = goredis.NewClient(redisOpts)
			defer redisCli.Close()
		}

		store, err := replay.NewPgCatalogStore(pool, redisCli)
		exitIfErr(err)

		adm, closeAdm, err := replay.NewFranzAdmin(brokers)
		exitIfErr(err)
		defer closeAdm()

		summary, err := replay.RebuildCatalog(ctx, store, adm, replay.RebuildOptions{
			Group:   *group,
			Topic:   events.TopicInventoryEvents,
			Timeout: *timeout,
		})
		exitIfErr(err)
		printJSON(summary)

	case "replay-dlq":
		src := replay.NewFranzDLQSource(brokers, events.TopicDLQ)
		var prod replay.TopicProducer
		if !*dryRun {
			p, closeProd, err := replay.NewFranzProducer(brokers)
			exitIfErr(err)
			defer closeProd()
			prod = p
		}

		summary, err := replay.ReplayDLQ(ctx, src, prod, replay.ReplayDLQOptions{
			EventType: *eventType,
			Limit:     *limit,
			DryRun:    *dryRun,
		})
		exitIfErr(err)
		printJSON(summary)

	default:
		fmt.Fprintf(os.Stderr, "usage: replay --mode=<rebuild-catalog|replay-dlq> [flags]\n")
		os.Exit(2)
	}
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		fmt.Fprintf(os.Stderr, "encode json: %v\n", err)
		os.Exit(1)
	}
}

func exitIfErr(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
