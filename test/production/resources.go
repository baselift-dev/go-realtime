package main

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type nodeResource struct {
	Endpoint         string             `json:"endpoint"`
	Region           string             `json:"region"`
	RSSBytes         float64            `json:"rss_bytes"`
	CPUSeconds       float64            `json:"cpu_seconds"`
	Goroutines       float64            `json:"goroutines"`
	ConnectedClients float64            `json:"connected_clients"`
	QueueFullErrors  float64            `json:"queue_full_errors"`
	MetricSeries     int                `json:"metric_series"`
	CDCPipeline      map[string]float64 `json:"cdc_pipeline,omitempty"`
}

type resourceSample struct {
	At                  time.Time      `json:"at"`
	Nodes               []nodeResource `json:"nodes"`
	DatabaseConnections int            `json:"database_connections"`
	RealtimeConnections int            `json:"realtime_connect_connections"`
	ClusterEventRows    int64          `json:"cluster_event_rows"`
	ClusterPresenceRows int64          `json:"cluster_presence_rows"`
	WALBytes            int64          `json:"wal_bytes"`
	SlotLagBytes        int64          `json:"slot_lag_bytes"`
}

func (r *runner) sampleResources(ctx context.Context) (resourceSample, error) {
	sample := resourceSample{At: time.Now().UTC()}
	for index, endpoint := range r.cfg.HTTPURLs {
		region := fmt.Sprintf("load-%c", 'a'+index)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics/"+region, nil)
		req.Header.Set("authorization", "Bearer "+r.adminToken)
		response, err := r.httpClient.Do(req)
		if err != nil {
			return sample, err
		}
		if response.StatusCode != http.StatusOK {
			response.Body.Close()
			return sample, fmt.Errorf("metrics %s returned %d", endpoint, response.StatusCode)
		}
		metrics := map[string]float64{}
		cdcPipeline := map[string]float64{}
		metricSeries := 0
		scanner := bufio.NewScanner(response.Body)
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			metricSeries++
			space := strings.LastIndexByte(line, ' ')
			if space < 0 {
				continue
			}
			value, parseErr := strconv.ParseFloat(strings.TrimSpace(line[space+1:]), 64)
			if parseErr != nil {
				continue
			}
			name := line[:space]
			switch {
			case strings.HasPrefix(name, "process_resident_memory_bytes"):
				metrics["rss"] += value
			case strings.HasPrefix(name, "process_cpu_seconds_total"):
				metrics["cpu"] += value
			case strings.HasPrefix(name, "go_goroutines"):
				metrics["goroutines"] += value
			case strings.HasPrefix(name, "realtime_connected_clients"):
				metrics["clients"] += value
			case strings.HasPrefix(name, "realtime_channel_error") && strings.Contains(name, `code="MessageQueueFull"`):
				metrics["queue_full"] += value
			case strings.HasPrefix(name, "realtime_cdc_pipeline_events_total"):
				if stage, ok := metricLabel(name, "stage"); ok {
					cdcPipeline[stage] += value
				}
			}
		}
		response.Body.Close()
		if err = scanner.Err(); err != nil {
			return sample, err
		}
		sample.Nodes = append(sample.Nodes, nodeResource{
			Endpoint: endpoint, Region: region, RSSBytes: metrics["rss"], CPUSeconds: metrics["cpu"],
			Goroutines: metrics["goroutines"], ConnectedClients: metrics["clients"], QueueFullErrors: metrics["queue_full"], MetricSeries: metricSeries, CDCPipeline: cdcPipeline,
		})
	}
	if err := r.db.QueryRow(ctx, `SELECT count(*)::int, count(*) FILTER (WHERE application_name='realtime_connect')::int FROM pg_stat_activity WHERE datname=current_database()`).Scan(&sample.DatabaseConnections, &sample.RealtimeConnections); err != nil {
		return sample, err
	}
	_ = r.db.QueryRow(ctx, `SELECT COALESCE((SELECT count(*) FROM _realtime.go_cluster_events),0)::bigint`).Scan(&sample.ClusterEventRows)
	_ = r.db.QueryRow(ctx, `SELECT COALESCE((SELECT count(*) FROM _realtime.go_cluster_presence),0)::bigint`).Scan(&sample.ClusterPresenceRows)
	_ = r.db.QueryRow(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),'0/0')::bigint`).Scan(&sample.WALBytes)
	_ = r.db.QueryRow(ctx, `SELECT COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn),0)::bigint FROM pg_replication_slots WHERE slot_name='load_realtime_slot_go'`).Scan(&sample.SlotLagBytes)
	return sample, nil
}

func metricLabel(series, label string) (string, bool) {
	marker := label + `="`
	start := strings.Index(series, marker)
	if start < 0 {
		return "", false
	}
	value := series[start+len(marker):]
	end := strings.IndexByte(value, '"')
	if end < 0 {
		return "", false
	}
	return value[:end], true
}

func sumQueueErrors(sample resourceSample) float64 {
	var total float64
	for _, node := range sample.Nodes {
		total += node.QueueFullErrors
	}
	return total
}

func sumRSS(sample resourceSample) float64 {
	var total float64
	for _, node := range sample.Nodes {
		total += node.RSSBytes
	}
	return total
}
