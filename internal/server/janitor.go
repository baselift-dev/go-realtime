package server

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/supabase-community/go-realtime/internal/tenant"
)

func (s *Server) runJanitor(ctx context.Context) {
	defer close(s.janitorDone)
	delay := s.janitorDelay(true)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			s.maintainTenants(ctx)
			timer.Reset(s.janitorDelay(false))
		}
	}
}

func (s *Server) janitorDelay(initial bool) time.Duration {
	delay := s.cfg.JanitorSchedule
	if s.cfg.JanitorRandomize {
		delay += time.Duration(rand.IntN(59)+1) * time.Minute
	}
	if initial {
		delay += s.cfg.JanitorRunAfter
	}
	return delay
}

func (s *Server) maintainTenants(ctx context.Context) {
	tenants, err := s.store.List(ctx)
	if err != nil {
		slog.Error("realtime tenant janitor list failed", "error", err)
		return
	}
	jobs := make(chan tenant.Tenant)
	var workers sync.WaitGroup
	workerCount := min(s.cfg.JanitorMaxChildren, len(tenants))
	for range workerCount {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for item := range jobs {
				if _, ok := item.PostgresSettings(); !ok {
					continue
				}
				maintenanceCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				err := s.tenantDB.Maintain(maintenanceCtx, item, time.Now().UTC())
				cancel()
				if err != nil {
					slog.Warn("realtime tenant janitor failed", "tenant", item.ExternalID, "error", err)
				}
			}
		}()
	}
	for _, item := range tenants {
		select {
		case <-ctx.Done():
			close(jobs)
			workers.Wait()
			return
		case jobs <- item:
		}
	}
	close(jobs)
	workers.Wait()
}
