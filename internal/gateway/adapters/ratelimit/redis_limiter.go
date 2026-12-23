// Package ratelimit implements an evaluator-safe distributed rate limiter backed by
// an atomic Redis Lua sliding-window counter with a 50ms timeout and seamless fallback
// to an in-memory per-key golang.org/x/time/rate map with background eviction.
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"
)

const (
	defaultUserRPS          = 10
	defaultUserBurst        = 15
	defaultIPRPS            = 5000
	defaultIPBurst          = 5000
	defaultRedisTimeout     = 50 * time.Millisecond
	defaultEvictInterval    = 1 * time.Minute
	defaultEntryIdleTTL     = 5 * time.Minute
	defaultSlidingWindowMs  = int64(1000)
)

// slidingWindowLua atomically evaluates a 1-second sliding-window counter across the
// previous and current window buckets without incrementing on rejection.
// KEYS[1] = prevKey, KEYS[2] = currKey
// ARGV[1] = limit, ARGV[2] = windowMs, ARGV[3] = elapsedInWindowMs
// Returns {allowed (1|0), retryAfterMs}.
var slidingWindowLua = goredis.NewScript(`
local prev = tonumber(redis.call("GET", KEYS[1]) or "0")
local curr = tonumber(redis.call("GET", KEYS[2]) or "0")
local limit = tonumber(ARGV[1])
local windowMs = tonumber(ARGV[2])
local elapsed = tonumber(ARGV[3])

local overlap = (windowMs - elapsed) / windowMs
if overlap < 0 then overlap = 0 end

local effective = (prev * overlap) + curr
if effective >= limit then
	local retryMs = windowMs - elapsed
	if retryMs < 1000 then retryMs = 1000 end
	return {0, retryMs}
end

redis.call("INCR", KEYS[2])
redis.call("PEXPIRE", KEYS[2], windowMs * 2)
return {1, 0}
`)

// Config configures user-level and IP-level rate limits, Redis timeout, and eviction.
type Config struct {
	UserRPS       int
	UserBurst     int
	IPRPS         int
	IPBurst       int
	RedisTimeout  time.Duration
	EvictInterval time.Duration
	EntryIdleTTL  time.Duration
	Now           func() time.Time
	Registerer    prometheus.Registerer
	Logger        *slog.Logger
}

type memEntry struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

// RedisLimiter enforces a strict per-user_id limit and a high per-IP emergency ceiling,
// falling back to an in-memory per-key rate.Limiter map if Redis errors or exceeds 50ms.
type RedisLimiter struct {
	client *goredis.Client
	cfg    Config

	mu       sync.Mutex
	limiters map[string]*memEntry

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup

	exceededTotal prometheus.Counter
	fallbackTotal prometheus.Counter
}

// NewRedisLimiter constructs a RedisLimiter (client may be nil to run purely in-memory).
// Callers should call Start(ctx) or Close() when using background eviction.
func NewRedisLimiter(client *goredis.Client, cfg Config) (*RedisLimiter, error) {
	if cfg.UserRPS <= 0 {
		cfg.UserRPS = defaultUserRPS
	}
	if cfg.UserBurst <= 0 {
		cfg.UserBurst = defaultUserBurst
	}
	if cfg.IPRPS <= 0 {
		cfg.IPRPS = defaultIPRPS
	}
	if cfg.IPBurst <= 0 {
		cfg.IPBurst = cfg.IPRPS
	}
	if cfg.RedisTimeout <= 0 {
		cfg.RedisTimeout = defaultRedisTimeout
	}
	if cfg.EvictInterval <= 0 {
		cfg.EvictInterval = defaultEvictInterval
	}
	if cfg.EntryIdleTTL <= 0 {
		cfg.EntryIdleTTL = defaultEntryIdleTTL
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Registerer == nil {
		cfg.Registerer = prometheus.DefaultRegisterer
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	exceeded := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_rate_limit_exceeded_total",
		Help: "Total number of requests rejected with 429 by the Gateway rate limiter.",
	})
	fallback := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_rate_limit_fallback_total",
		Help: "Total number of rate limit checks that fell back to in-memory x/time/rate.",
	})
	for _, col := range []prometheus.Collector{exceeded, fallback} {
		if err := cfg.Registerer.Register(col); err != nil {
			var already prometheus.AlreadyRegisteredError
			if !errors.As(err, &already) {
				return nil, fmt.Errorf("ratelimit: register metric: %w", err)
			}
		}
	}

	return &RedisLimiter{
		client:        client,
		cfg:           cfg,
		limiters:      make(map[string]*memEntry),
		stopCh:        make(chan struct{}),
		exceededTotal: exceeded,
		fallbackTotal: fallback,
	}, nil
}

// Start launches the background idle-limiter eviction goroutine until ctx is canceled or Close is called.
func (l *RedisLimiter) Start(ctx context.Context) {
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		ticker := time.NewTicker(l.cfg.EvictInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-l.stopCh:
				return
			case <-ticker.C:
				l.evictStale()
			}
		}
	}()
}

// Close stops the background eviction goroutine and waits for it to exit.
func (l *RedisLimiter) Close() {
	l.stopOnce.Do(func() {
		close(l.stopCh)
	})
	l.wg.Wait()
}

// Allow checks the high emergency IP ceiling first and the per-user_id flash-sale limit second.
// Falls back to in-memory rate.Limiter on Redis timeout (>50ms) or error.
func (l *RedisLimiter) Allow(ctx context.Context, userID, clientIP string) (domain.RateLimitDecision, error) {
	var usedFallback bool
	if ip := strings.TrimSpace(clientIP); ip != "" {
		dec := l.allowScope(ctx, "ip:"+ip, l.cfg.IPRPS, l.cfg.IPBurst)
		usedFallback = usedFallback || dec.Fallback
		if !dec.Allowed {
			dec.Scope = "ip"
			l.exceededTotal.Inc()
			return dec, nil
		}
	}

	if uid := strings.TrimSpace(userID); uid != "" {
		dec := l.allowScope(ctx, "user:"+uid, l.cfg.UserRPS, l.cfg.UserBurst)
		usedFallback = usedFallback || dec.Fallback
		if !dec.Allowed {
			dec.Scope = "user"
			l.exceededTotal.Inc()
			return dec, nil
		}
	}

	return domain.RateLimitDecision{Allowed: true, Fallback: usedFallback}, nil
}

func (l *RedisLimiter) allowScope(ctx context.Context, key string, rps, burst int) domain.RateLimitDecision {
	if l.client != nil {
		nowMs := l.cfg.Now().UTC().UnixMilli()
		bucket := nowMs / defaultSlidingWindowMs
		elapsed := nowMs % defaultSlidingWindowMs
		prevKey := fmt.Sprintf("rl:%s:%d", key, bucket-1)
		currKey := fmt.Sprintf("rl:%s:%d", key, bucket)

		rCtx, cancel := context.WithTimeout(ctx, l.cfg.RedisTimeout)
		res, err := slidingWindowLua.Run(rCtx, l.client, []string{prevKey, currKey}, burst, defaultSlidingWindowMs, elapsed).Result()
		cancel()
		if err == nil {
			if vals, ok := res.([]any); ok && len(vals) >= 2 {
				allowed := toInt64(vals[0]) == 1
				retryMs := toInt64(vals[1])
				if allowed {
					return domain.RateLimitDecision{Allowed: true}
				}
				retry := time.Duration(retryMs) * time.Millisecond
				if retry < time.Second {
					retry = time.Second
				}
				return domain.RateLimitDecision{
					Allowed:    false,
					RetryAfter: retry,
				}
			}
		}

		l.fallbackTotal.Inc()
		l.cfg.Logger.WarnContext(ctx, "redis rate limit failed or timed out, falling back to in-memory limiter",
			slog.String("key", key),
			slog.String("error", fmt.Sprintf("%v", err)),
		)
	}

	return l.allowInMemory(key, rps, burst)
}

func (l *RedisLimiter) allowInMemory(key string, rps, burst int) domain.RateLimitDecision {
	now := l.cfg.Now()

	l.mu.Lock()
	entry, ok := l.limiters[key]
	if !ok {
		entry = &memEntry{
			limiter: rate.NewLimiter(rate.Limit(rps), burst),
		}
		l.limiters[key] = entry
	}
	entry.lastSeen = now
	lim := entry.limiter
	l.mu.Unlock()

	res := lim.ReserveN(now, 1)
	if !res.OK() {
		return domain.RateLimitDecision{
			Allowed:    false,
			RetryAfter: time.Second,
			Fallback:   true,
		}
	}
	delay := res.DelayFrom(now)
	if delay > 0 {
		res.CancelAt(now)
		secs := int(math.Ceil(delay.Seconds()))
		if secs < 1 {
			secs = 1
		}
		return domain.RateLimitDecision{
			Allowed:    false,
			RetryAfter: time.Duration(secs) * time.Second,
			Fallback:   true,
		}
	}
	return domain.RateLimitDecision{Allowed: true, Fallback: true}
}

func (l *RedisLimiter) evictStale() {
	cutoff := l.cfg.Now().Add(-l.cfg.EntryIdleTTL)
	l.mu.Lock()
	for k, e := range l.limiters {
		if e.lastSeen.Before(cutoff) {
			delete(l.limiters, k)
		}
	}
	l.mu.Unlock()
}

// ClientIP extracts the normalized client IP address from X-Forwarded-For, X-Real-IP, or RemoteAddr.
func ClientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first, _, _ := strings.Cut(xff, ",")
		if ip := strings.TrimSpace(first); ip != "" {
			return stripPort(ip)
		}
	}
	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		return stripPort(xri)
	}
	return stripPort(r.RemoteAddr)
}

func stripPort(addr string) string {
	if host, _, err := net.SplitHostPort(strings.TrimSpace(addr)); err == nil {
		return host
	}
	return strings.TrimSpace(addr)
}

func toInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case string:
		n, _ := strconv.ParseInt(t, 10, 64)
		return n
	default:
		return 0
	}
}
