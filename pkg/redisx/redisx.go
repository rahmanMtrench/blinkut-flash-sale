// Package redisx constructs go-redis clients from either host:port addresses (REDIS_ADDR)
// or full connection URLs (REDIS_URL, including redis:// and rediss:// for Aiven Valkey / Render Key Value).
package redisx

import (
	"crypto/tls"
	"os"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// ParseOptions resolves addrOrURL into *goredis.Options.
// If addrOrURL starts with redis:// or rediss://, goredis.ParseURL is used.
func ParseOptions(addrOrURL string, dialTimeout, readTimeout, writeTimeout time.Duration) (*goredis.Options, error) {
	raw := strings.TrimSpace(addrOrURL)
	if raw == "" {
		raw = "localhost:6379"
	}

	var opts *goredis.Options
	if strings.HasPrefix(raw, "redis://") || strings.HasPrefix(raw, "rediss://") {
		parsed, err := goredis.ParseURL(raw)
		if err != nil {
			return nil, err
		}
		opts = parsed
	} else {
		opts = &goredis.Options{
			Addr:     raw,
			Username: strings.TrimSpace(os.Getenv("REDIS_USERNAME")),
			Password: os.Getenv("REDIS_PASSWORD"),
		}
		if b, err := strconv.ParseBool(strings.TrimSpace(os.Getenv("REDIS_TLS"))); err == nil && b {
			opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
	}

	if dialTimeout > 0 {
		opts.DialTimeout = dialTimeout
	}
	if opts.TLSConfig != nil && opts.DialTimeout > 0 && opts.DialTimeout < 500*time.Millisecond {
		// Allow sufficient time for remote TLS handshakes (e.g. Aiven Valkey).
		opts.DialTimeout = 500 * time.Millisecond
	}
	if readTimeout > 0 {
		opts.ReadTimeout = readTimeout
	}
	if writeTimeout > 0 {
		opts.WriteTimeout = writeTimeout
	}
	if b, err := strconv.ParseBool(strings.TrimSpace(os.Getenv("REDIS_TLS_INSECURE_SKIP_VERIFY"))); err == nil && b && opts.TLSConfig != nil {
		opts.TLSConfig.InsecureSkipVerify = true
	}
	return opts, nil
}

// NewClientFromEnv resolves REDIS_URL (falling back to REDIS_ADDR, then localhost:6379)
// and returns an initialized *goredis.Client.
func NewClientFromEnv(dialTimeout, readTimeout, writeTimeout time.Duration) (*goredis.Client, error) {
	target := strings.TrimSpace(os.Getenv("REDIS_URL"))
	if target == "" {
		target = strings.TrimSpace(os.Getenv("REDIS_ADDR"))
	}
	opts, err := ParseOptions(target, dialTimeout, readTimeout, writeTimeout)
	if err != nil {
		return nil, err
	}
	return goredis.NewClient(opts), nil
}
