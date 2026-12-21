// Package shutdown coordinates graceful process termination on OS signals
// (SIGINT/SIGTERM) with bounded-timeout LIFO cleanup hooks.
package shutdown

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Hook represents a named shutdown callback receiving a deadline-bounded context.
type Hook struct {
	Name string
	Fn   func(context.Context) error
}

// Coordinator listens for OS termination signals or parent context cancellation and
// runs registered cleanup hooks in LIFO order within a bounded drain timeout.
// All methods are safe for concurrent use.
type Coordinator struct {
	ctx          context.Context
	stop         context.CancelFunc
	drainTimeout time.Duration
	mu           sync.Mutex
	hooks        []Hook
}

// New constructs a Coordinator wired to os.Interrupt and syscall.SIGTERM via signal.NotifyContext.
// If drainTimeout <= 0, it defaults to 10 seconds. Callers should defer coord.Stop().
func New(parent context.Context, drainTimeout time.Duration) *Coordinator {
	if parent == nil {
		parent = context.Background()
	}
	if drainTimeout <= 0 {
		drainTimeout = 10 * time.Second
	}
	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	return &Coordinator{
		ctx:          ctx,
		stop:         stop,
		drainTimeout: drainTimeout,
	}
}

// Context returns the signal-aware context canceled when a shutdown signal arrives.
func (c *Coordinator) Context() context.Context {
	return c.ctx
}

// Stop releases OS signal notification resources associated with the Coordinator.
func (c *Coordinator) Stop() {
	c.stop()
}

// Register appends a shutdown hook to be executed in LIFO order during Wait.
// Nil functions are ignored.
func (c *Coordinator) Register(name string, fn func(context.Context) error) {
	if fn == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hooks = append(c.hooks, Hook{Name: name, Fn: fn})
}

// Wait blocks until Context() is canceled, then executes all registered hooks in LIFO order
// under a shared drainTimeout deadline. Any hook errors or timeout errors are joined and returned.
func (c *Coordinator) Wait() error {
	<-c.ctx.Done()
	c.stop()

	c.mu.Lock()
	snapshot := make([]Hook, len(c.hooks))
	copy(snapshot, c.hooks)
	c.mu.Unlock()

	drainCtx, cancel := context.WithTimeout(context.Background(), c.drainTimeout)
	defer cancel()

	var errs []error
	for i := len(snapshot) - 1; i >= 0; i-- {
		h := snapshot[i]
		if err := runHookWithTimeout(drainCtx, h); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// runHookWithTimeout executes a single hook while guarding against hooks that ignore context cancellation.
func runHookWithTimeout(ctx context.Context, h Hook) error {
	done := make(chan error, 1)
	go func() {
		done <- h.Fn(ctx)
	}()

	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("shutdown hook %q: %w", h.Name, err)
		}
		return nil
	case <-ctx.Done():
		// Wait briefly for cooperative goroutine exit so callers do not leak goroutines on clean handlers.
		select {
		case err := <-done:
			if err != nil {
				return fmt.Errorf("shutdown hook %q: %w", h.Name, err)
			}
		case <-time.After(25 * time.Millisecond):
		}
		return fmt.Errorf("shutdown hook %q: %w", h.Name, ctx.Err())
	}
}
