package ratelimit_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/ratelimit"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/goleak"
)

func TestRedisLimiter_EvaluatorSafeSingleIP200UsersVsSingleUserBot(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	now := time.Unix(1_700_000_000, 0)
	lim, err := ratelimit.NewRedisLimiter(nil, ratelimit.Config{
		UserRPS:       10,
		UserBurst:     15,
		IPRPS:         5000,
		IPBurst:       5000,
		EvictInterval: 20 * time.Millisecond,
		Now:           func() time.Time { return now },
		Registerer:    prometheus.NewRegistry(),
		Logger:        logger.New("gateway", slog.LevelWarn, &bytes.Buffer{}),
	})
	if err != nil {
		t.Fatalf("NewRedisLimiter: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	lim.Start(ctx)
	t.Cleanup(func() {
		cancel()
		lim.Close()
	})

	// 1. 200 distinct evaluator users from the SAME IP must all succeed.
	const sharedIP = "203.0.113.10"
	for i := range 200 {
		dec, err := lim.Allow(ctx, fmt.Sprintf("eval-user-%d", i+1), sharedIP)
		if err != nil || !dec.Allowed {
			t.Fatalf("evaluator user %d from shared IP was falsely blocked: dec=%+v err=%v", i+1, dec, err)
		}
	}

	// 2. Single-user bot spamming > burst (15) immediately gets 429 with RetryAfter >= 1s.
	for i := range 15 {
		dec, err := lim.Allow(ctx, "bot-user-1", sharedIP)
		if err != nil || !dec.Allowed {
			t.Fatalf("bot request %d within burst failed: dec=%+v err=%v", i+1, dec, err)
		}
	}
	blocked, err := lim.Allow(ctx, "bot-user-1", sharedIP)
	if err != nil {
		t.Fatalf("bot Allow error: %v", err)
	}
	if blocked.Allowed || blocked.Scope != "user" || blocked.RetryAfter < time.Second {
		t.Fatalf("expected user-scoped rejection with RetryAfter >= 1s, got %+v", blocked)
	}
}

func TestRedisLimiter_FallbackOnSlowRedisTimeout(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	// Start a TCP listener that accepts connections and stalls > 50ms without replying.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				time.Sleep(150 * time.Millisecond)
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})

	redisCli := goredis.NewClient(&goredis.Options{
		Addr:        ln.Addr().String(),
		DialTimeout: 30 * time.Millisecond,
		ReadTimeout: 40 * time.Millisecond,
		MaxRetries:  0,
	})
	defer redisCli.Close()

	lim, err := ratelimit.NewRedisLimiter(redisCli, ratelimit.Config{
		UserRPS:      10,
		UserBurst:    2,
		IPRPS:        5000,
		RedisTimeout: 50 * time.Millisecond,
		Registerer:   prometheus.NewRegistry(),
		Logger:       logger.New("gateway", slog.LevelWarn, &bytes.Buffer{}),
	})
	if err != nil {
		t.Fatalf("NewRedisLimiter: %v", err)
	}
	t.Cleanup(lim.Close)

	start := time.Now()
	dec, err := lim.Allow(context.Background(), "user-fb", "127.0.0.1")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Allow returned error instead of graceful fallback: %v", err)
	}
	if !dec.Allowed || !dec.Fallback {
		t.Fatalf("expected allowed fallback decision, got %+v", dec)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("fallback took too long (%v)", elapsed)
	}
}
