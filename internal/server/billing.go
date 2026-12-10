package server

import (
	"context"
	"log/slog"
	"time"

	"github.com/supabase-community/go-realtime/internal/metrics"
)

const billingInterval = 5 * time.Second

func (s *Server) runBillingLogger(ctx context.Context) {
	defer close(s.billingDone)
	ticker := time.NewTicker(billingInterval)
	defer ticker.Stop()
	previous := map[string]metrics.BillingSnapshot{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			previous = s.emitBillingMetrics(previous)
		}
	}
}

func (s *Server) emitBillingMetrics(previous map[string]metrics.BillingSnapshot) map[string]metrics.BillingSnapshot {
	snapshots, err := s.metric.BillingSnapshots()
	if err != nil {
		slog.Warn("collect billing metrics failed", "error", err)
		return previous
	}
	next := make(map[string]metrics.BillingSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		next[snapshot.Tenant] = snapshot
		prior := previous[snapshot.Tenant]
		events := nonNegativeDelta(snapshot.Events, prior.Events)
		dbEvents := nonNegativeDelta(snapshot.DBEvents, prior.DBEvents)
		presenceEvents := nonNegativeDelta(snapshot.PresenceEvents, prior.PresenceEvents)
		if snapshot.Connected <= 0 && snapshot.ConnectedCluster <= 0 && events == 0 && dbEvents == 0 && presenceEvents == 0 {
			continue
		}
		slog.Info("Billing metrics: [:realtime, :connections]",
			"project", snapshot.Tenant,
			"measurements", map[string]any{
				"connected": int64(snapshot.Connected), "connected_cluster": int64(snapshot.ConnectedCluster),
				"limit": s.localTenantConnectionLimit(snapshot.Tenant),
			},
		)
		logBillingCounter(snapshot.Tenant, "events", events)
		logBillingCounter(snapshot.Tenant, "db_events", dbEvents)
		logBillingCounter(snapshot.Tenant, "presence_events", presenceEvents)
	}
	return next
}

func logBillingCounter(tenantID, event string, value float64) {
	if value <= 0 {
		return
	}
	slog.Info("Billing metrics: [:realtime, :rate_counter, :channel, :"+event+"]",
		"project", tenantID, "measurements", map[string]any{"sum": int64(value)},
	)
}

func nonNegativeDelta(current, previous float64) float64 {
	if current < previous {
		return current
	}
	return current - previous
}

func (s *Server) localTenantConnectionLimit(tenantID string) int {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()
	for _, client := range s.clients {
		if client.tenant.ExternalID == tenantID {
			return client.tenant.MaxConcurrentUsers
		}
	}
	return 0
}
