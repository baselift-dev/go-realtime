package server

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

type fixedWindow struct {
	mu    sync.Mutex
	start time.Time
	count int
}

type rateWindow interface {
	Allow(limit int, n int, period time.Duration) bool
}

const (
	eventRatePeriod     = 5 * time.Second
	eventRateMaxBuckets = 12
)

func (s *Server) allowRate(ctx context.Context, tenantID, kind string, limit, amount int, period time.Duration, local rateWindow) bool {
	if s.cluster == nil {
		return local.Allow(limit, amount, period)
	}
	clusterLimit, ok := clusterRateLimit(kind, limit, amount, period)
	if !ok {
		return false
	}
	allowed, err := s.cluster.AllowRate(ctx, tenantID, kind, clusterLimit, amount, period)
	if err != nil {
		slog.Warn("cluster rate-limit check failed", "tenant", tenantID, "kind", kind, "error", err)
		// A PostgreSQL Change has already been durably committed and consumed
		// from WAL by the time it reaches this admission point. Dropping it when
		// the coordination database is temporarily slow creates an unrecoverable
		// subscriber gap. Degrade to the native-style process-local counter for
		// database changes; client-originated writes and joins remain fail-closed.
		return clusterRateFailureFallback(kind, limit, amount, period, local)
	}
	return allowed
}

func clusterRateFailureFallback(kind string, limit, amount int, period time.Duration, local rateWindow) bool {
	if kind != "db_events" {
		return false
	}
	return local.Allow(limit, amount, period)
}

func clusterRateLimit(kind string, limit, amount int, period time.Duration) (int, bool) {
	if kind != "events" && kind != "db_events" || period <= time.Second || limit <= 0 {
		return limit, true
	}
	// Native batch admission compares the batch count with the configured
	// per-second rate even though the shared counter itself ticks every five
	// seconds. Keep that bound before translating the PostgreSQL fixed bucket.
	if kind == "events" && amount > limit {
		return 0, false
	}
	seconds := int(period / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	return limit * seconds, true
}

// rollingWindow mirrors the native RateCounter admission shape for events: a
// request observes completed five-second buckets, while accepted work accrues
// in the current bucket. The per-second average spans at most twelve buckets
// (one minute) and therefore decays gradually instead of resetting at an
// arbitrary wall-clock boundary.
type rollingWindow struct {
	mu       sync.Mutex
	lastTick time.Time
	current  int
	buckets  []int
}

type databaseRateWindow struct {
	rollingWindow
}

func (w *rollingWindow) Allow(limit, n int, period time.Duration) bool {
	return w.allowAt(limit, n, period, time.Now())
}

func (w *rollingWindow) allowAt(limit, n int, period time.Duration, now time.Time) bool {
	return w.allowAtMode(limit, n, period, now, true)
}

func (w *rollingWindow) allowAtMode(limit, n int, period time.Duration, now time.Time, precheckBatch bool) bool {
	if limit <= 0 {
		return true
	}
	if n < 1 {
		return false
	}
	if period <= 0 {
		period = time.Second
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.lastTick.IsZero() {
		w.lastTick = now
		// Native RateCounter schedules an immediate initial tick, so a newly
		// created counter exposes one completed zero bucket.
		w.buckets = []int{0}
	}
	elapsed := int(now.Sub(w.lastTick) / period)
	if elapsed > 0 {
		completed := w.current
		w.current = 0
		if elapsed >= eventRateMaxBuckets {
			w.buckets = make([]int, eventRateMaxBuckets)
		} else {
			w.buckets = append(w.buckets, completed)
			for i := 1; i < elapsed; i++ {
				w.buckets = append(w.buckets, 0)
			}
			if len(w.buckets) > eventRateMaxBuckets {
				w.buckets = w.buckets[len(w.buckets)-eventRateMaxBuckets:]
			}
		}
		w.lastTick = w.lastTick.Add(time.Duration(elapsed) * period)
	}
	sum := 0
	for _, count := range w.buckets {
		sum += count
	}
	average := 0.0
	if len(w.buckets) > 0 {
		average = float64(sum) / float64(len(w.buckets)) / period.Seconds()
	}
	if n == 1 || !precheckBatch {
		if average >= float64(limit) {
			return false
		}
	} else if average+float64(n) > float64(limit) {
		return false
	}
	w.current += n
	return true
}

func (w *databaseRateWindow) Allow(limit, n int, period time.Duration) bool {
	return w.allowAtMode(limit, n, period, time.Now(), false)
}

func (w *fixedWindow) Allow(limit int, n int, period time.Duration) bool {
	if limit <= 0 {
		return true
	}
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.start.IsZero() || now.Sub(w.start) >= period {
		w.start = now
		w.count = 0
	}
	if w.count+n > limit {
		return false
	}
	w.count += n
	return true
}

type tenantLimits struct {
	mu       sync.Mutex
	events   map[string]*rollingWindow
	dbEvents map[string]*databaseRateWindow
	joins    map[string]*fixedWindow
	presence map[string]*fixedWindow
}

func newTenantLimits() *tenantLimits {
	return &tenantLimits{events: map[string]*rollingWindow{}, dbEvents: map[string]*databaseRateWindow{}, joins: map[string]*fixedWindow{}, presence: map[string]*fixedWindow{}}
}
func (l *tenantLimits) presenceEvent(id string) *fixedWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.presence[id] == nil {
		l.presence[id] = &fixedWindow{}
	}
	return l.presence[id]
}
func (l *tenantLimits) event(id string) *rollingWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.events[id] == nil {
		l.events[id] = &rollingWindow{}
	}
	return l.events[id]
}
func (l *tenantLimits) dbEvent(id string) *databaseRateWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.dbEvents[id] == nil {
		l.dbEvents[id] = &databaseRateWindow{}
	}
	return l.dbEvents[id]
}
func (l *tenantLimits) join(id string) *fixedWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.joins[id] == nil {
		l.joins[id] = &fixedWindow{}
	}
	return l.joins[id]
}

func (l *tenantLimits) reset(id string, events, joins, presence bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if events {
		delete(l.events, id)
		delete(l.dbEvents, id)
	}
	if joins {
		delete(l.joins, id)
	}
	if presence {
		delete(l.presence, id)
	}
}

func (l *tenantLimits) resetKinds(id string, kinds []string) {
	events, joins, presence := false, false, false
	for _, kind := range kinds {
		switch kind {
		case "events", "db_events":
			events = true
		case "joins":
			joins = true
		case "presence":
			presence = true
		}
	}
	l.reset(id, events, joins, presence)
}
