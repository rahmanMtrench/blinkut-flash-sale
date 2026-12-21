// Package cleanup provides a reusable background ticker that prunes expired or
// previously published rows older than a configurable retention window (default 7 days)
// so long-running deployments do not suffer unbounded disk growth.
package cleanup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	// DefaultRetention is the default 7-day retention window for pruned rows.
	DefaultRetention = 7 * 24 * time.Hour
	defaultInterval  = 1 * time.Hour
	defaultTimeout   = 30 * time.Second
)

// PruneTask describes a named cleanup operation invoked with a precomputed cutoff timestamp.
// Fn should delete rows older than cutoff and return the count of deleted rows.
type PruneTask struct {
	Name      string
	Retention time.Duration
	Fn        func(ctx context.Context, cutoff time.Time) (int64, error)
}

// Config configures a Cleaner instance. Zero values use safe defaults.
type Config struct {
	Interval    time.Duration
	TaskTimeout time.Duration
	Clock       func() time.Time
	Logger      *slog.Logger
}

// Cleaner executes registered PruneTask callbacks periodically until context cancellation.
// Safe to run in a dedicated background goroutine.
type Cleaner struct {
	cfg   Config
	tasks []PruneTask
}

// New constructs a Cleaner with cfg and the provided PruneTask list.
func New(cfg Config, tasks ...PruneTask) *Cleaner {
	if cfg.Interval <= 0 {
		cfg.Interval = defaultInterval
	}
	if cfg.TaskTimeout <= 0 {
		cfg.TaskTimeout = defaultTimeout
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	taskCopy := append([]PruneTask(nil), tasks...)
	return &Cleaner{
		cfg:   cfg,
		tasks: taskCopy,
	}
}

// RunOnce executes every registered PruneTask once under TaskTimeout and joins any errors.
// A failing task does not prevent subsequent tasks in the cycle from running.
func (c *Cleaner) RunOnce(ctx context.Context) error {
	now := c.cfg.Clock().UTC()
	var errs []error

	for _, task := range c.tasks {
		if task.Fn == nil {
			continue
		}
		retention := task.Retention
		if retention <= 0 {
			retention = DefaultRetention
		}
		cutoff := now.Add(-retention)

		taskCtx, cancel := context.WithTimeout(ctx, c.cfg.TaskTimeout)
		deleted, err := task.Fn(taskCtx, cutoff)
		cancel()
		if err != nil {
			c.cfg.Logger.WarnContext(ctx, "cleanup task failed",
				slog.String("task", task.Name),
				slog.String("error", err.Error()),
			)
			errs = append(errs, fmt.Errorf("cleanup task %q: %w", task.Name, err))
			continue
		}
		if deleted > 0 {
			c.cfg.Logger.InfoContext(ctx, "cleanup pruned rows",
				slog.String("task", task.Name),
				slog.Int64("deleted", deleted),
			)
		}
	}
	return errors.Join(errs...)
}

// Run ticks every Config.Interval, invoking RunOnce until ctx is canceled.
// Always exits cleanly with nil error upon context cancellation.
func (c *Cleaner) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			_ = c.RunOnce(ctx)
		}
	}
}
