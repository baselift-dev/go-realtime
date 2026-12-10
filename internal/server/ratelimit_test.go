package server

import (
	"testing"
	"time"
)

func TestRollingWindowUsesNativeCompletedBucketAverage(t *testing.T) {
	var window rollingWindow
	now := time.Unix(1_700_000_000, 0)

	// The current five-second bucket is deliberately invisible to admission,
	// matching Realtime.RateCounter. Ten events can therefore arrive as a burst.
	for i := 0; i < 10; i++ {
		if !window.allowAt(1, 1, eventRatePeriod, now) {
			t.Fatalf("event %d in the current bucket was rejected", i+1)
		}
	}
	if window.allowAt(1, 1, eventRatePeriod, now.Add(eventRatePeriod)) {
		t.Fatal("event was admitted after the completed-bucket average reached the limit")
	}
	if !window.allowAt(1, 1, eventRatePeriod, now.Add(2*eventRatePeriod)) {
		t.Fatal("event was not admitted after an empty bucket reduced the rolling average")
	}
}

func TestRollingWindowBatchChecksAveragePlusBatchSize(t *testing.T) {
	var window rollingWindow
	now := time.Unix(1_700_000_000, 0)
	if !window.allowAt(10, 10, eventRatePeriod, now) {
		t.Fatal("batch exactly at the limit was rejected")
	}
	if window.allowAt(10, 11, eventRatePeriod, now) {
		t.Fatal("batch larger than the limit was admitted")
	}
}

func TestDatabaseRateWindowCountsSubscriptionBurstAfterAdmission(t *testing.T) {
	var window databaseRateWindow
	now := time.Unix(1_700_000_000, 0)
	if !window.allowAtMode(1, 10, eventRatePeriod, now, false) {
		t.Fatal("current database-subscription burst was rejected before the native counter tick")
	}
	if window.allowAtMode(1, 1, eventRatePeriod, now.Add(eventRatePeriod), false) {
		t.Fatal("database change was admitted after the completed average reached the limit")
	}
}

func TestRollingWindowKeepsTwelveBuckets(t *testing.T) {
	var window rollingWindow
	now := time.Unix(1_700_000_000, 0)
	if !window.allowAt(100, 1, eventRatePeriod, now) {
		t.Fatal("initial event was rejected")
	}
	if !window.allowAt(100, 1, eventRatePeriod, now.Add(30*eventRatePeriod)) {
		t.Fatal("event after a long idle period was rejected")
	}
	if got := len(window.buckets); got != eventRateMaxBuckets {
		t.Fatalf("bucket count=%d want=%d", got, eventRateMaxBuckets)
	}
	for i, count := range window.buckets {
		if count != 0 {
			t.Fatalf("bucket %d retained stale count %d after long idle", i, count)
		}
	}
}

func TestClusterEventRateTranslation(t *testing.T) {
	limit, ok := clusterRateLimit("events", 100, 1, eventRatePeriod)
	if !ok || limit != 500 {
		t.Fatalf("cluster limit=(%d,%v) want=(500,true)", limit, ok)
	}
	if _, ok = clusterRateLimit("events", 100, 101, eventRatePeriod); ok {
		t.Fatal("batch larger than the configured per-second rate was accepted")
	}
	limit, ok = clusterRateLimit("joins", 100, 1, time.Second)
	if !ok || limit != 100 {
		t.Fatalf("non-event limit=(%d,%v) want=(100,true)", limit, ok)
	}
}

func TestClusterRateFailureFallsBackOnlyForCommittedDatabaseChanges(t *testing.T) {
	var database databaseRateWindow
	if !clusterRateFailureFallback("db_events", 100, 1, eventRatePeriod, &database) {
		t.Fatal("committed database change was dropped during cluster coordination failure")
	}
	var events rollingWindow
	if clusterRateFailureFallback("events", 100, 1, eventRatePeriod, &events) {
		t.Fatal("client-originated event did not fail closed during cluster coordination failure")
	}
}

func TestTenantLimitsResetChangedCounters(t *testing.T) {
	limits := newTenantLimits()
	event := limits.event("tenant-one")
	dbEvent := limits.dbEvent("tenant-one")
	join := limits.join("tenant-one")
	presence := limits.presenceEvent("tenant-one")
	limits.reset("tenant-one", true, false, true)
	if limits.event("tenant-one") == event {
		t.Fatal("event counter was not reset")
	}
	if limits.dbEvent("tenant-one") == dbEvent {
		t.Fatal("database event counter was not reset with the shared max-events setting")
	}
	if limits.join("tenant-one") != join {
		t.Fatal("unchanged join counter was reset")
	}
	if limits.presenceEvent("tenant-one") == presence {
		t.Fatal("presence counter was not reset")
	}
}
