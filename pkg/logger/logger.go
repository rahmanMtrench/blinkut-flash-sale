// Package logger provides a structured JSON log/slog logger that automatically
// enriches every record with service, level, and context-propagated correlation_id.
package logger

import (
	"context"
	"io"
	"log/slog"
	"os"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
)

// ContextHandler wraps an underlying slog.Handler to automatically inject the
// correlation_id attribute extracted from context.Context at the top level of
// every JSON log record, even when WithGroup is active.
// It is safe for concurrent use by multiple goroutines.
type ContextHandler struct {
	base       slog.Handler
	inner      slog.Handler
	groups     []string
	groupAttrs [][]slog.Attr
}

// Enabled reports whether the underlying handler is enabled for the given log level.
func (h *ContextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

// Handle extracts correlation_id from ctx (if present) and emits it as a top-level
// JSON attribute alongside service and level.
func (h *ContextHandler) Handle(ctx context.Context, r slog.Record) error {
	corrID, hasCorr := correlation.FromContext(ctx)
	if len(h.groups) == 0 {
		if !hasCorr {
			return h.inner.Handle(ctx, r)
		}
		cloned := r.Clone()
		cloned.AddAttrs(slog.String("correlation_id", corrID))
		return h.inner.Handle(ctx, cloned)
	}

	// Re-wrap grouped attributes manually around h.base so correlation_id remains top-level for Promtail/Loki.
	recAttrs := make([]slog.Attr, 0, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		recAttrs = append(recAttrs, a)
		return true
	})

	nested := recAttrs
	for i := len(h.groups) - 1; i >= 0; i-- {
		combined := make([]any, 0, len(h.groupAttrs[i])+len(nested))
		for _, a := range h.groupAttrs[i] {
			combined = append(combined, a)
		}
		for _, a := range nested {
			combined = append(combined, a)
		}
		nested = []slog.Attr{slog.Group(h.groups[i], combined...)}
	}

	top := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	if hasCorr {
		top.AddAttrs(slog.String("correlation_id", corrID))
	}
	top.AddAttrs(nested...)
	return h.base.Handle(ctx, top)
}

// WithAttrs returns a new ContextHandler preserving pre-bound attributes at the current group depth.
func (h *ContextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(h.groups) == 0 {
		return &ContextHandler{
			base:  h.base.WithAttrs(attrs),
			inner: h.inner.WithAttrs(attrs),
		}
	}
	copiedGroupAttrs := make([][]slog.Attr, len(h.groupAttrs))
	copy(copiedGroupAttrs, h.groupAttrs)
	last := len(copiedGroupAttrs) - 1
	copiedGroupAttrs[last] = append(append([]slog.Attr(nil), copiedGroupAttrs[last]...), attrs...)
	return &ContextHandler{
		base:       h.base,
		inner:      h.inner.WithAttrs(attrs),
		groups:     h.groups,
		groupAttrs: copiedGroupAttrs,
	}
}

// WithGroup returns a new ContextHandler scoped under the given attribute group name.
func (h *ContextHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	groups := append(append([]string(nil), h.groups...), name)
	groupAttrs := append(append([][]slog.Attr(nil), h.groupAttrs...), nil)
	return &ContextHandler{
		base:       h.base,
		inner:      h.inner.WithGroup(name),
		groups:     groups,
		groupAttrs: groupAttrs,
	}
}

// New constructs a JSON-formatted *slog.Logger bound to service at the specified minimum level.
// If w is nil, output defaults to os.Stdout. Every emitted log entry includes "service",
// "level", and "correlation_id" (when present on context.Context).
func New(service string, level slog.Level, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	jsonHandler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
	})
	withService := jsonHandler.WithAttrs([]slog.Attr{slog.String("service", service)})
	return slog.New(&ContextHandler{
		base:  withService,
		inner: withService,
	})
}
