// Package mcp implements a Model Context Protocol (MCP) JSON-RPC 2.0 server supporting
// both --transport=stdio (for Claude/Cursor) and HTTP SSE (/mcp/sse + /mcp/message),
// exposing query_error_spikes, trace_correlation_id, and get_system_health.
package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/application"
)

// Server exposes Blinkut AI Ops diagnostics over MCP stdio and HTTP SSE transports.
// Safe for concurrent use by multiple HTTP clients.
type Server struct {
	analyzer *application.Analyzer
	mu       sync.RWMutex
	sessions map[string]chan []byte
}

// NewServer constructs an MCP Server backed by analyzer.
func NewServer(analyzer *application.Analyzer) *Server {
	return &Server{
		analyzer: analyzer,
		sessions: make(map[string]chan []byte),
	}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id,omitempty"`
	Result  any       `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolCallParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// ServeStdio reads newline-delimited JSON-RPC 2.0 requests from r and writes responses
// to w until EOF or ctx cancellation.
func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var writeMu sync.Mutex

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		respBytes, hasResp := s.handleRawMessage(ctx, []byte(line))
		if !hasResp {
			continue
		}
		writeMu.Lock()
		_, err := w.Write(append(respBytes, '\n'))
		writeMu.Unlock()
		if err != nil {
			return err
		}
	}
	return scanner.Err()
}

// HandleSSE serves the MCP HTTP SSE endpoint on GET /mcp/sse and also accepts direct
// JSON-RPC 2.0 POST requests on /mcp/sse for stateless HTTP MCP clients.
func (s *Server) HandleSSE(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}
		respBytes, hasResp := s.handleRawMessage(r.Context(), body)
		if !hasResp {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(respBytes)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	sessionID := uuid.NewString()
	ch := make(chan []byte, 32)
	s.mu.Lock()
	s.sessions[sessionID] = ch
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.sessions, sessionID)
		close(ch)
		s.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	_, _ = fmt.Fprintf(w, "event: endpoint\ndata: /mcp/message?sessionId=%s\n\n", sessionID)
	flusher.Flush()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			_, _ = fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		case msg, open := <-ch:
			if !open {
				return
			}
			_, _ = fmt.Fprintf(w, "event: message\ndata: %s\n\n", string(msg))
			flusher.Flush()
		}
	}
}

// HandleMessage processes JSON-RPC 2.0 POST requests for an active SSE sessionId.
func (s *Server) HandleMessage(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	respBytes, hasResp := s.handleRawMessage(r.Context(), body)
	if !hasResp {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	sessionID := r.URL.Query().Get("sessionId")
	if sessionID != "" {
		s.mu.RLock()
		ch, ok := s.sessions[sessionID]
		s.mu.RUnlock()
		if ok {
			select {
			case ch <- respBytes:
			default:
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(respBytes)
}

func (s *Server) handleRawMessage(ctx context.Context, raw []byte) ([]byte, bool) {
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		b, _ := json.Marshal(rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32700, Message: "parse error"},
		})
		return b, true
	}

	if req.ID == nil && strings.HasPrefix(req.Method, "notifications/") {
		return nil, false
	}

	var resp rpcResponse
	resp.JSONRPC = "2.0"
	resp.ID = req.ID

	switch req.Method {
	case "initialize":
		resp.Result = map[string]any{
			"protocolVersion": "2024-11-05",
			"capabilities": map[string]any{
				"tools": map[string]any{},
			},
			"serverInfo": map[string]any{
				"name":    "blinkut-aiops",
				"version": "1.0.0",
			},
		}
	case "ping":
		resp.Result = map[string]any{}
	case "tools/list":
		resp.Result = map[string]any{
			"tools": toolDefinitions(),
		}
	case "tools/call":
		var params toolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			resp.Error = &rpcError{Code: -32602, Message: "invalid tools/call params"}
			break
		}
		res, toolErr := s.executeTool(ctx, params)
		if toolErr != nil {
			resp.Result = map[string]any{
				"content": []map[string]any{{"type": "text", "text": toolErr.Error()}},
				"isError": true,
			}
			break
		}
		pretty, _ := json.MarshalIndent(res, "", "  ")
		resp.Result = map[string]any{
			"content": []map[string]any{{"type": "text", "text": string(pretty)}},
		}
	default:
		resp.Error = &rpcError{Code: -32601, Message: "method not found: " + req.Method}
	}

	b, _ := json.Marshal(resp)
	return b, true
}

func (s *Server) executeTool(ctx context.Context, params toolCallParams) (any, error) {
	switch params.Name {
	case "query_error_spikes":
		startStr, _ := params.Arguments["start_time"].(string)
		endStr, _ := params.Arguments["end_time"].(string)
		service, _ := params.Arguments["service"].(string)

		now := time.Now().UTC()
		start := now.Add(-15 * time.Minute)
		end := now
		if startStr != "" {
			parsed, err := time.Parse(time.RFC3339, startStr)
			if err != nil {
				return nil, fmt.Errorf("invalid start_time (want RFC3339): %w", err)
			}
			start = parsed
		}
		if endStr != "" {
			parsed, err := time.Parse(time.RFC3339, endStr)
			if err != nil {
				return nil, fmt.Errorf("invalid end_time (want RFC3339): %w", err)
			}
			end = parsed
		}
		return s.analyzer.QueryErrorSpikes(ctx, start, end, service)

	case "trace_correlation_id":
		corrID, _ := params.Arguments["correlation_id"].(string)
		return s.analyzer.TraceCorrelationID(ctx, corrID)

	case "get_system_health":
		return s.analyzer.GetSystemHealth(ctx)

	default:
		return nil, fmt.Errorf("unknown tool %q", params.Name)
	}
}

func toolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "query_error_spikes",
			"description": "Query Prometheus RED metrics and Loki error logs for a service over a time range.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"start_time": map[string]any{"type": "string", "description": "RFC3339 start timestamp"},
					"end_time":   map[string]any{"type": "string", "description": "RFC3339 end timestamp"},
					"service":    map[string]any{"type": "string", "description": "Service name (checkout, inventory, catalog, gateway, notifier, or all)"},
				},
				"required": []string{"start_time", "end_time", "service"},
			},
		},
		{
			"name":        "trace_correlation_id",
			"description": "Trace all structured logs across Blinkut services for a correlation_id.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"correlation_id": map[string]any{"type": "string", "description": "X-Correlation-ID value"},
				},
				"required": []string{"correlation_id"},
			},
		},
		{
			"name":        "get_system_health",
			"description": "Check live health across all 6 Blinkut services and return current cluster metrics.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
	}
}
