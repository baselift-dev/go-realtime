package main

import (
	"fmt"
	"math"
	"time"
)

const (
	soakWarmup                        = time.Hour
	minimumEvaluatedSoak              = 23 * time.Hour
	maxRSSSlopeBytesPerHour           = 10 * 1024 * 1024
	maxGoroutineSlopePerHour          = 5
	maxDBConnectionSlopePerHour       = 1
	maxMetricSeriesSlopePerHour       = 2
	maxClusterEventSlopePerHour       = 500
	maxSlotLagBytes             int64 = 64 * 1024 * 1024
	maxClusterPresenceRows      int64 = 100
)

type soakThresholds struct {
	RSSSlopeBytesPerHour     float64 `json:"rss_slope_bytes_per_hour"`
	GoroutineSlopePerHour    float64 `json:"goroutine_slope_per_hour"`
	DBConnectionSlopePerHour float64 `json:"db_connection_slope_per_hour"`
	MetricSeriesSlopePerHour float64 `json:"metric_series_slope_per_hour"`
	ClusterEventSlopePerHour float64 `json:"cluster_event_slope_per_hour"`
	SlotLagBytes             int64   `json:"slot_lag_bytes"`
	ClusterPresenceRows      int64   `json:"cluster_presence_rows"`
}

type soakStability struct {
	Evaluated                 bool           `json:"evaluated"`
	Passed                    bool           `json:"passed"`
	Reason                    string         `json:"reason,omitempty"`
	Warmup                    string         `json:"warmup"`
	AnalyzedSamples           int            `json:"analyzed_samples"`
	AnalyzedDuration          string         `json:"analyzed_duration"`
	RSSStartBytes             float64        `json:"rss_start_bytes"`
	RSSEndBytes               float64        `json:"rss_end_bytes"`
	RSSPeakBytes              float64        `json:"rss_peak_bytes"`
	RSSSlopeBytesPerHour      float64        `json:"rss_slope_bytes_per_hour"`
	GoroutineSlopePerHour     float64        `json:"goroutine_slope_per_hour"`
	DBConnectionSlopePerHour  float64        `json:"db_connection_slope_per_hour"`
	MetricSeriesSlopePerHour  float64        `json:"metric_series_slope_per_hour"`
	ClusterEventSlopePerHour  float64        `json:"cluster_event_slope_per_hour"`
	WALGenerationBytesPerHour float64        `json:"wal_generation_bytes_per_hour"`
	MaxSlotLagBytes           int64          `json:"max_slot_lag_bytes"`
	MaxClusterPresenceRows    int64          `json:"max_cluster_presence_rows"`
	MinConnectedClients       float64        `json:"min_connected_clients"`
	MaxConnectedClients       float64        `json:"max_connected_clients"`
	StartDatabaseConnections  int            `json:"start_database_connections"`
	EndDatabaseConnections    int            `json:"end_database_connections"`
	StartMetricSeries         int            `json:"start_metric_series"`
	EndMetricSeries           int            `json:"end_metric_series"`
	Thresholds                soakThresholds `json:"thresholds"`
	Violations                []string       `json:"violations"`
}

func analyzeSoak(samples []resourceSample, requested time.Duration) soakStability {
	result := soakStability{
		Warmup: soakWarmup.String(),
		Thresholds: soakThresholds{
			RSSSlopeBytesPerHour: maxRSSSlopeBytesPerHour, GoroutineSlopePerHour: maxGoroutineSlopePerHour,
			DBConnectionSlopePerHour: maxDBConnectionSlopePerHour, MetricSeriesSlopePerHour: maxMetricSeriesSlopePerHour,
			ClusterEventSlopePerHour: maxClusterEventSlopePerHour, SlotLagBytes: maxSlotLagBytes,
			ClusterPresenceRows: maxClusterPresenceRows,
		},
	}
	if requested < minimumEvaluatedSoak {
		result.Reason = fmt.Sprintf("requires at least %s; requested %s", minimumEvaluatedSoak, requested)
		return result
	}
	if len(samples) < 2 {
		result.Reason = "fewer than two resource samples"
		return result
	}
	windowStart := samples[0].At.Add(soakWarmup)
	window := make([]resourceSample, 0, len(samples))
	for _, sample := range samples {
		if !sample.At.Before(windowStart) {
			window = append(window, sample)
		}
	}
	if len(window) < 2 {
		result.Reason = "fewer than two post-warm-up samples"
		return result
	}
	result.Evaluated = true
	result.Passed = true
	result.AnalyzedSamples = len(window)
	result.AnalyzedDuration = window[len(window)-1].At.Sub(window[0].At).Round(time.Second).String()
	result.RSSStartBytes, result.RSSEndBytes = sumRSS(window[0]), sumRSS(window[len(window)-1])
	result.StartDatabaseConnections, result.EndDatabaseConnections = window[0].DatabaseConnections, window[len(window)-1].DatabaseConnections
	result.StartMetricSeries, result.EndMetricSeries = sumMetricSeries(window[0]), sumMetricSeries(window[len(window)-1])
	result.MinConnectedClients = math.Inf(1)

	result.RSSSlopeBytesPerHour = sampleSlope(window, func(sample resourceSample) float64 { return sumRSS(sample) })
	result.GoroutineSlopePerHour = sampleSlope(window, func(sample resourceSample) float64 { return sumGoroutines(sample) })
	result.DBConnectionSlopePerHour = sampleSlope(window, func(sample resourceSample) float64 { return float64(sample.DatabaseConnections) })
	result.MetricSeriesSlopePerHour = sampleSlope(window, func(sample resourceSample) float64 { return float64(sumMetricSeries(sample)) })
	result.ClusterEventSlopePerHour = sampleSlope(window, func(sample resourceSample) float64 { return float64(sample.ClusterEventRows) })
	result.WALGenerationBytesPerHour = sampleSlope(window, func(sample resourceSample) float64 { return float64(sample.WALBytes) })
	for _, sample := range window {
		if rss := sumRSS(sample); rss > result.RSSPeakBytes {
			result.RSSPeakBytes = rss
		}
		clients := sumConnectedClients(sample)
		if clients < result.MinConnectedClients {
			result.MinConnectedClients = clients
		}
		if clients > result.MaxConnectedClients {
			result.MaxConnectedClients = clients
		}
		if sample.SlotLagBytes > result.MaxSlotLagBytes {
			result.MaxSlotLagBytes = sample.SlotLagBytes
		}
		if sample.ClusterPresenceRows > result.MaxClusterPresenceRows {
			result.MaxClusterPresenceRows = sample.ClusterPresenceRows
		}
	}

	check := func(failed bool, format string, values ...any) {
		if !failed {
			return
		}
		result.Passed = false
		result.Violations = append(result.Violations, fmt.Sprintf(format, values...))
	}
	check(result.RSSSlopeBytesPerHour > maxRSSSlopeBytesPerHour, "RSS slope %.0f bytes/hour exceeds %.0f", result.RSSSlopeBytesPerHour, float64(maxRSSSlopeBytesPerHour))
	check(result.GoroutineSlopePerHour > maxGoroutineSlopePerHour, "goroutine slope %.2f/hour exceeds %.2f", result.GoroutineSlopePerHour, float64(maxGoroutineSlopePerHour))
	check(result.DBConnectionSlopePerHour > maxDBConnectionSlopePerHour, "database connection slope %.2f/hour exceeds %.2f", result.DBConnectionSlopePerHour, float64(maxDBConnectionSlopePerHour))
	check(result.MetricSeriesSlopePerHour > maxMetricSeriesSlopePerHour, "metric series slope %.2f/hour exceeds %.2f", result.MetricSeriesSlopePerHour, float64(maxMetricSeriesSlopePerHour))
	check(result.ClusterEventSlopePerHour > maxClusterEventSlopePerHour, "cluster event row slope %.2f/hour exceeds %.2f", result.ClusterEventSlopePerHour, float64(maxClusterEventSlopePerHour))
	check(result.MaxSlotLagBytes > maxSlotLagBytes, "slot lag %d exceeds %d bytes", result.MaxSlotLagBytes, maxSlotLagBytes)
	check(result.MaxClusterPresenceRows > maxClusterPresenceRows, "cluster presence rows %d exceeds %d", result.MaxClusterPresenceRows, maxClusterPresenceRows)
	return result
}

func sampleSlope(samples []resourceSample, value func(resourceSample) float64) float64 {
	if len(samples) < 2 {
		return 0
	}
	origin := samples[0].At
	var sumX, sumY, sumXY, sumXX float64
	for _, sample := range samples {
		x := sample.At.Sub(origin).Hours()
		y := value(sample)
		sumX += x
		sumY += y
		sumXY += x * y
		sumXX += x * x
	}
	n := float64(len(samples))
	denominator := n*sumXX - sumX*sumX
	if denominator == 0 {
		return 0
	}
	return (n*sumXY - sumX*sumY) / denominator
}

func sumGoroutines(sample resourceSample) float64 {
	var total float64
	for _, node := range sample.Nodes {
		total += node.Goroutines
	}
	return total
}

func sumConnectedClients(sample resourceSample) float64 {
	var total float64
	for _, node := range sample.Nodes {
		total += node.ConnectedClients
	}
	return total
}

func sumMetricSeries(sample resourceSample) int {
	var total int
	for _, node := range sample.Nodes {
		total += node.MetricSeries
	}
	return total
}
