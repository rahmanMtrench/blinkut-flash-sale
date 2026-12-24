// Package llm implements ports.Synthesizer using Gemini or OpenAI APIs when configured,
// with a deterministic evidence-based synthesizer fallback when no API keys are present or
// an upstream LLM call fails.
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
)

const defaultLLMTimeout = 10 * time.Second

// Config configures optional external LLM credentials and model names.
type Config struct {
	GeminiAPIKey string
	GeminiModel  string
	OpenAIAPIKey string
	OpenAIModel  string
	Timeout      time.Duration
}

// Synthesizer produces grounded incident root-cause summaries. Safe for concurrent use.
type Synthesizer struct {
	cfg        Config
	httpClient *http.Client
}

// NewSynthesizer constructs a Synthesizer with automatic fallback to deterministic synthesis.
func NewSynthesizer(cfg Config) *Synthesizer {
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultLLMTimeout
	}
	if cfg.GeminiModel == "" {
		cfg.GeminiModel = "gemini-3.5-flash-lite"
	}
	if cfg.OpenAIModel == "" {
		cfg.OpenAIModel = "gpt-4o-mini"
	}
	return &Synthesizer{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: cfg.Timeout,
		},
	}
}

// Synthesize calls Gemini or OpenAI if configured, always falling back to
// DeterministicSynthesize so the copilot never fails due to missing or degraded LLM APIs.
func (s *Synthesizer) Synthesize(ctx context.Context, question string, evidence domain.DiagnosticEvidence) (string, error) {
	if s.cfg.GeminiAPIKey != "" {
		if ans, err := s.callGemini(ctx, question, evidence); err == nil && strings.TrimSpace(ans) != "" {
			return strings.TrimSpace(ans), nil
		}
	}
	if s.cfg.OpenAIAPIKey != "" {
		if ans, err := s.callOpenAI(ctx, question, evidence); err == nil && strings.TrimSpace(ans) != "" {
			return strings.TrimSpace(ans), nil
		}
	}
	return DeterministicSynthesize(evidence), nil
}

// DeterministicSynthesize builds a clear, grounded root-cause explanation strictly from
// observed Prometheus metrics, grouped error logs, and cross-service correlation traces.
func DeterministicSynthesize(ev domain.DiagnosticEvidence) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Root-cause analysis for service=%s (%s to %s UTC): ",
		ev.Service,
		ev.TimeWindow.Start.UTC().Format("15:04:05"),
		ev.TimeWindow.End.UTC().Format("15:04:05"),
	)

	if len(ev.TopErrors) == 0 {
		fmt.Fprintf(&b, "No ERROR logs matched in this window (error_rate=%.2f req/s, p95=%.3fs, 429_rate=%.2f/s, outbox_lag=%.2fs).",
			ev.Metrics.ErrorRateRPS,
			ev.Metrics.P95LatencySeconds,
			ev.Metrics.RateLimit429Rate,
			ev.Metrics.OutboxLagSeconds,
		)
		return b.String()
	}

	fmt.Fprintf(&b, "Observed %d total errors across %d distinct failure modes. Primary drivers: ",
		ev.Metrics.ErrorCount, len(ev.TopErrors),
	)

	maxGroups := len(ev.TopErrors)
	if maxGroups > 5 {
		maxGroups = 5
	}
	parts := make([]string, 0, maxGroups)
	for i := 0; i < maxGroups; i++ {
		g := ev.TopErrors[i]
		label := g.ErrorCode
		if label == "" {
			label = g.Message
		} else if g.Message != "" && g.Message != g.ErrorCode {
			label = fmt.Sprintf("%s (%s)", g.ErrorCode, g.Message)
		}
		parts = append(parts, fmt.Sprintf("%d x %s", g.Count, label))
	}
	b.WriteString(strings.Join(parts, "; "))
	b.WriteString(".")

	fmt.Fprintf(&b, " Metrics: error_rate=%.2f/s, p95_latency=%.3fs, 429_rate=%.2f/s, outbox_lag=%.2fs, dlq_total=%.0f.",
		ev.Metrics.ErrorRateRPS,
		ev.Metrics.P95LatencySeconds,
		ev.Metrics.RateLimit429Rate,
		ev.Metrics.OutboxLagSeconds,
		ev.Metrics.DLQTotal,
	)

	if len(ev.SampleCorrelationIDs) > 0 {
		limit := len(ev.SampleCorrelationIDs)
		if limit > 5 {
			limit = 5
		}
		fmt.Fprintf(&b, " Sample correlation_ids: %s.", strings.Join(ev.SampleCorrelationIDs[:limit], ", "))
	}

	if len(ev.CorrelatedTraces) > 0 {
		for _, tr := range ev.CorrelatedTraces {
			if len(tr.Services) > 1 {
				fmt.Fprintf(&b, " Cross-service trace %s spanned [%s] (%d events, %d errors).",
					tr.CorrelationID, strings.Join(tr.Services, " -> "), tr.TotalEvents, tr.ErrorCount)
				break
			}
		}
	}

	return b.String()
}

func (s *Synthesizer) buildPrompt(question string, evidence domain.DiagnosticEvidence) string {
	raw, _ := json.Marshal(evidence)
	return fmt.Sprintf("You are the Blinkut Flash Sale SRE AI Ops Copilot. Answer the user's question concisely using ONLY the verified telemetry JSON below. Cite exact error counts, error codes, metrics, and correlation IDs.\nQuestion: %s\nTelemetry:\n%s", question, string(raw))
}

func (s *Synthesizer) callGemini(ctx context.Context, question string, evidence domain.DiagnosticEvidence) (string, error) {
	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()

	payload := map[string]any{
		"contents": []map[string]any{
			{"parts": []map[string]string{{"text": s.buildPrompt(question, evidence)}}},
		},
	}
	raw, _ := json.Marshal(payload)
	endpoint := fmt.Sprintf("https://generativelanguage.googleapis.com/v1beta/models/%s:generateContent?key=%s", s.cfg.GeminiModel, s.cfg.GeminiAPIKey)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("gemini status %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var parsed struct {
		Candidates []struct {
			Content struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", err
	}
	if len(parsed.Candidates) > 0 && len(parsed.Candidates[0].Content.Parts) > 0 {
		return parsed.Candidates[0].Content.Parts[0].Text, nil
	}
	return "", fmt.Errorf("gemini empty response")
}

func (s *Synthesizer) callOpenAI(ctx context.Context, question string, evidence domain.DiagnosticEvidence) (string, error) {
	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()

	payload := map[string]any{
		"model": s.cfg.OpenAIModel,
		"messages": []map[string]string{
			{"role": "system", "content": "You are the Blinkut Flash Sale SRE AI Ops Copilot. Be concise and cite exact telemetry counts and correlation IDs."},
			{"role": "user", "content": s.buildPrompt(question, evidence)},
		},
	}
	raw, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, "https://api.openai.com/v1/chat/completions", bytes.NewReader(raw))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.cfg.OpenAIAPIKey)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("openai status %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var parsed struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", err
	}
	if len(parsed.Choices) > 0 {
		return parsed.Choices[0].Message.Content, nil
	}
	return "", fmt.Errorf("openai empty response")
}
