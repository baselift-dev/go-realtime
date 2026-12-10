package main

import (
	"testing"
	"time"
)

func TestAnalyzeSoakDetectsGrowth(t *testing.T) {
	start := time.Date(2026, 9, 20, 0, 0, 0, 0, time.UTC)
	samples := []resourceSample{
		soakSample(start, 100, 10, 20, 1000, 1000),
		soakSample(start.Add(time.Hour), 200, 10, 20, 2000, 1100),
		soakSample(start.Add(2*time.Hour), 220+20*1024*1024, 30, 30, 4000, 1200),
	}
	result := analyzeSoak(samples, 24*time.Hour)
	if !result.Evaluated || result.Passed || len(result.Violations) == 0 {
		t.Fatalf("expected evaluated failure, got %#v", result)
	}
}

func TestAnalyzeSoakSkipsShortRun(t *testing.T) {
	result := analyzeSoak(nil, 5*time.Minute)
	if result.Evaluated || result.Passed || result.Reason == "" {
		t.Fatalf("unexpected short-run analysis: %#v", result)
	}
}

func soakSample(at time.Time, rss float64, goroutines float64, db int, events int64, wal int64) resourceSample {
	return resourceSample{
		At: at, DatabaseConnections: db, ClusterEventRows: events, WALBytes: wal, SlotLagBytes: 10,
		Nodes: []nodeResource{{RSSBytes: rss, Goroutines: goroutines, ConnectedClients: 67, MetricSeries: 100}},
	}
}
