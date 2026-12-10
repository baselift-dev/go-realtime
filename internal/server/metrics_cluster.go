package server

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/supabase-community/go-realtime/internal/cluster"
)

type metricsChunk struct {
	source string
	data   []byte
}

func (s *Server) serveMetrics(w http.ResponseWriter, r *http.Request) {
	chunks, err := s.collectMetrics(r.Context(), r.PathValue("region"))
	if err != nil {
		slog.Warn("cluster metrics collection incomplete", "region", r.PathValue("region"), "error", err)
	}
	w.Header().Set("content-type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	for _, chunk := range chunks {
		if _, writeErr := w.Write(chunk); writeErr != nil {
			return
		}
	}
}

func (s *Server) collectMetrics(ctx context.Context, region string) ([][]byte, error) {
	includeLocal := region == "" || region == s.cfg.Region
	chunks := make([][]byte, 0, 1)
	if includeLocal {
		chunks = append(chunks, s.localMetrics())
	}
	if s.cluster == nil {
		return chunks, nil
	}

	nodes, err := s.cluster.Nodes(ctx)
	if err != nil {
		return chunks, fmt.Errorf("list cluster nodes: %w", err)
	}
	expected := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		if node.ID != s.cluster.NodeID() && (region == "" || node.Region == region) {
			expected[node.ID] = struct{}{}
		}
	}
	if len(expected) == 0 {
		return chunks, nil
	}

	requestID := uuid.NewString()
	responses := make(chan metricsChunk, len(expected))
	s.metricsRPCMu.Lock()
	s.metricsRPC[requestID] = responses
	s.metricsRPCMu.Unlock()
	defer func() {
		s.metricsRPCMu.Lock()
		delete(s.metricsRPC, requestID)
		s.metricsRPCMu.Unlock()
	}()
	if err = s.cluster.Publish(ctx, cluster.Event{Kind: "metrics_request", TenantID: region, SenderID: requestID, Event: s.cluster.NodeID()}); err != nil {
		return chunks, fmt.Errorf("publish metrics request: %w", err)
	}

	timer := time.NewTimer(s.cfg.MetricsRPCTimeout)
	defer timer.Stop()
	seen := make(map[string]struct{}, len(expected))
	for len(seen) < len(expected) {
		select {
		case <-ctx.Done():
			return chunks, ctx.Err()
		case <-timer.C:
			return chunks, fmt.Errorf("timed out after %s waiting for %d of %d nodes", s.cfg.MetricsRPCTimeout, len(expected)-len(seen), len(expected))
		case response := <-responses:
			if _, wanted := expected[response.source]; !wanted {
				continue
			}
			if _, duplicate := seen[response.source]; duplicate {
				continue
			}
			seen[response.source] = struct{}{}
			chunks = append(chunks, response.data)
		}
	}
	return chunks, nil
}

func (s *Server) localMetrics() []byte {
	s.updateGauges()
	recorder := httptest.NewRecorder()
	promhttp.HandlerFor(s.metric.Registry, promhttp.HandlerOpts{}).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return append([]byte(nil), recorder.Body.Bytes()...)
}

func (s *Server) handleMetricsRequest(event cluster.Event) {
	if s.cluster == nil || event.Event == s.cluster.NodeID() || event.TenantID != "" && event.TenantID != s.cfg.Region {
		return
	}
	data := s.localMetrics()
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.MetricsRPCTimeout)
	defer cancel()
	if err := s.cluster.Publish(ctx, cluster.Event{Kind: "metrics_response", SenderID: event.SenderID, Event: event.Event, Binary: data}); err != nil {
		slog.Warn("cluster metrics response failed", "request_id", event.SenderID, "error", err)
	}
}

func (s *Server) handleMetricsResponse(event cluster.Event) {
	if s.cluster == nil || event.Event != s.cluster.NodeID() {
		return
	}
	s.metricsRPCMu.Lock()
	response := s.metricsRPC[event.SenderID]
	s.metricsRPCMu.Unlock()
	if response == nil {
		return
	}
	select {
	case response <- metricsChunk{source: event.Source, data: append([]byte(nil), event.Binary...)}:
	default:
	}
}
