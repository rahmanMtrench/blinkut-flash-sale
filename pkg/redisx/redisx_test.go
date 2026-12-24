package redisx

import (
	"testing"
	"time"
)

func TestParseOptions_HostPort(t *testing.T) {
	opts, err := ParseOptions("redis:6379", 50*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("ParseOptions: %v", err)
	}
	if opts.Addr != "redis:6379" {
		t.Fatalf("expected Addr=redis:6379, got %q", opts.Addr)
	}
	if opts.TLSConfig != nil {
		t.Fatal("expected nil TLSConfig for plaintext host:port")
	}
}

func TestParseOptions_RedissURL(t *testing.T) {
	opts, err := ParseOptions("rediss://default:s3cr3t@valkey.aivencloud.com:12345", 2*time.Second, 500*time.Millisecond, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("ParseOptions(rediss): %v", err)
	}
	if opts.Addr != "valkey.aivencloud.com:12345" {
		t.Fatalf("unexpected Addr: %q", opts.Addr)
	}
	if opts.Username != "default" || opts.Password != "s3cr3t" {
		t.Fatalf("unexpected credentials: user=%q pass=%q", opts.Username, opts.Password)
	}
	if opts.TLSConfig == nil {
		t.Fatal("expected non-nil TLSConfig for rediss:// URL")
	}
}

func TestNewClientFromEnv_PrefersRedisURL(t *testing.T) {
	t.Setenv("REDIS_URL", "redis://red-123:6379")
	t.Setenv("REDIS_ADDR", "localhost:6379")

	cli, err := NewClientFromEnv(50*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("NewClientFromEnv: %v", err)
	}
	defer cli.Close()

	if cli.Options().Addr != "red-123:6379" {
		t.Fatalf("expected REDIS_URL to take precedence, got %q", cli.Options().Addr)
	}
}
