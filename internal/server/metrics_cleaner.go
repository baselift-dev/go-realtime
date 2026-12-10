package server

import (
	"context"
	"log/slog"
	"time"
)

const vacantMetricThreshold = 10 * time.Minute

func (s *Server) runMetricsCleaner(ctx context.Context) {
	defer close(s.cleanerDone)
	ticker := time.NewTicker(s.cfg.MetricsCleanerInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			for _, tenantID := range s.metric.CleanupVacant(now.Add(-vacantMetricThreshold)) {
				slog.Info("pruned vacant tenant metrics", "tenant", tenantID)
			}
		}
	}
}
