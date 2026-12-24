// Package metrics provides Prometheus RED (Rate, Errors, Duration) HTTP instrumentation
// middleware labeled by service, route, method, and status code.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// REDMetrics holds Prometheus collectors tracking HTTP request rate, 5xx errors,
// and request latency histograms for a single service.
// Safe for concurrent use by HTTP handler goroutines.
type REDMetrics struct {
	service  string
	gatherer prometheus.Gatherer
	requests *prometheus.CounterVec
	errors   *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// NewRED registers RED Prometheus collectors with reg (defaulting to prometheus.DefaultRegisterer
// if nil) and returns an initialized REDMetrics instance bound to service.
func NewRED(service string, reg prometheus.Registerer) *REDMetrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	labels := []string{"service", "route", "method", "status"}

	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "Total number of HTTP requests processed.",
	}, labels)

	errs := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "http_request_errors_total",
		Help: "Total number of HTTP requests resulting in 5xx server errors.",
	}, labels)

	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request latency distribution in seconds.",
		Buckets: []float64{0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	}, labels)

	reg.MustRegister(requests, errs, duration)

	var gatherer prometheus.Gatherer
	if g, ok := reg.(prometheus.Gatherer); ok {
		gatherer = g
	} else {
		gatherer = prometheus.DefaultGatherer
	}

	return &REDMetrics{
		service:  service,
		gatherer: gatherer,
		requests: requests,
		errors:   errs,
		duration: duration,
	}
}

// Middleware instruments an http.Handler with RED metrics. routeFn maps each request
// to a bounded-cardinality route template (defaulting to r.URL.Path when nil).
func (m *REDMetrics) Middleware(routeFn func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(sw, r)

			route := r.URL.Path
			if routeFn != nil {
				if mapped := routeFn(r); mapped != "" {
					route = mapped
				}
			}
			statusStr := strconv.Itoa(sw.status)
			elapsed := time.Since(start).Seconds()

			m.requests.WithLabelValues(m.service, route, r.Method, statusStr).Inc()
			if sw.status >= http.StatusInternalServerError {
				m.errors.WithLabelValues(m.service, route, r.Method, statusStr).Inc()
			}
			m.duration.WithLabelValues(m.service, route, r.Method, statusStr).Observe(elapsed)
		})
	}
}

// Handler returns an HTTP handler serving Prometheus metrics from this instance's gatherer.
func (m *REDMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.gatherer, promhttp.HandlerOpts{})
}

// statusWriter intercepts WriteHeader to capture the HTTP status code for RED labeling.
type statusWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

// WriteHeader records code on the first call and delegates to the wrapped ResponseWriter.
func (w *statusWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

// Write ensures implicit 200 status tracking before writing response bytes.
func (w *statusWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.wroteHeader = true
	}
	return w.ResponseWriter.Write(p)
}

// Unwrap exposes the underlying ResponseWriter for http.ResponseController compatibility.
func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// Flush delegates streaming flushes to the underlying ResponseWriter when supported (e.g., MCP SSE).
func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
