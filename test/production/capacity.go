package main

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"
)

type capacityLevelResult struct {
	TargetConnections  int              `json:"target_connections"`
	ActiveConnections  int              `json:"active_connections"`
	ConnectionFailures int              `json:"connection_failures"`
	RampSeconds        float64          `json:"ramp_seconds"`
	JoinP50MS          float64          `json:"join_p50_ms"`
	JoinP95MS          float64          `json:"join_p95_ms"`
	JoinP99MS          float64          `json:"join_p99_ms"`
	Messages           int              `json:"messages"`
	ExpectedDeliveries int64            `json:"expected_deliveries"`
	Deliveries         int64            `json:"deliveries"`
	ElapsedSeconds     float64          `json:"elapsed_seconds"`
	IngressPerSecond   float64          `json:"ingress_per_second"`
	DeliveryPerSecond  float64          `json:"delivery_per_second"`
	DeliveryLatency    observerSnapshot `json:"delivery_latency"`
	Resources          resourceSample   `json:"resources"`
}

type capacityResult struct {
	AssumedPeak int                   `json:"assumed_peak_connections"`
	Levels      []capacityLevelResult `json:"levels"`
	BendLevel   int                   `json:"bend_level,omitempty"`
	MaxPassing  int                   `json:"max_passing_connections"`
	Recommended int                   `json:"recommended_connections_with_30_percent_headroom"`
}

func (r *runner) capacity(ctx context.Context) (capacityResult, error) {
	result := capacityResult{AssumedPeak: 1000}
	obs := newObserver()
	var clients []*wsClient
	defer closeClients(clients)
	for _, target := range r.cfg.Levels {
		if target < len(clients) {
			return result, fmt.Errorf("capacity levels must be increasing")
		}
		add := target - len(clients)
		batch := make([]*wsClient, add)
		joins := make([]int64, add)
		var failures int
		var mu sync.Mutex
		semaphore := make(chan struct{}, 100)
		var wg sync.WaitGroup
		rampStarted := time.Now()
		batchCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		for index := 0; index < add; index++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				semaphore <- struct{}{}
				defer func() { <-semaphore }()
				global := len(clients) + index
				client, joinDuration, err := r.joinClient(batchCtx, joinSpec{
					Tenant: capacityTenant, Node: global, Topic: "realtime:capacity", Token: r.serviceToken, Read: true,
				}, obs)
				if err != nil {
					mu.Lock()
					failures++
					mu.Unlock()
					return
				}
				batch[index], joins[index] = client, joinDuration.Nanoseconds()
			}(index)
		}
		wg.Wait()
		cancel()
		for _, client := range batch {
			if client != nil {
				clients = append(clients, client)
			}
		}
		joinValues := joins[:0]
		for _, value := range joins {
			if value > 0 {
				joinValues = append(joinValues, value)
			}
		}
		sort.Slice(joinValues, func(i, j int) bool { return joinValues[i] < joinValues[j] })
		level := capacityLevelResult{
			TargetConnections: target, ActiveConnections: len(clients), ConnectionFailures: failures,
			RampSeconds: time.Since(rampStarted).Seconds(), JoinP50MS: durationPercentile(joinValues, .50),
			JoinP95MS: durationPercentile(joinValues, .95), JoinP99MS: durationPercentile(joinValues, .99), Messages: r.cfg.Messages,
		}
		if len(clients) < 2 {
			result.Levels = append(result.Levels, level)
			if result.BendLevel == 0 {
				result.BendLevel = target
			}
			continue
		}
		mark := obs.mark()
		baseline := mark.events["broadcast"]
		expected := int64(r.cfg.Messages * (len(clients) - 1))
		level.ExpectedDeliveries = expected
		started := time.Now()
		for seq := 0; seq < r.cfg.Messages; seq++ {
			payload := map[string]any{"type": "broadcast", "event": "capacity", "payload": map[string]any{
				"seq": seq, "sent_ns": strconv.FormatInt(time.Now().UnixNano(), 10), "padding": "capacity",
			}}
			if err := clients[0].write([]any{"capacity", nil, "realtime:capacity", "broadcast", payload}); err != nil {
				return result, fmt.Errorf("capacity send at %d: %w", target, err)
			}
		}
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			snapshot := obs.snapshot()
			if snapshot.Events["broadcast"]-baseline >= expected {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		level.ElapsedSeconds = time.Since(started).Seconds()
		interval := obs.since(mark)
		level.Deliveries = interval.Events["broadcast"]
		level.DeliveryLatency = interval
		level.IngressPerSecond = float64(r.cfg.Messages) / level.ElapsedSeconds
		level.DeliveryPerSecond = float64(level.Deliveries) / level.ElapsedSeconds
		resourceCtx, resourceCancel := context.WithTimeout(ctx, 15*time.Second)
		level.Resources, _ = r.sampleResources(resourceCtx)
		resourceCancel()
		result.Levels = append(result.Levels, level)
		passing := failures == 0 && level.Deliveries == expected
		if passing {
			result.MaxPassing = target
		} else if result.BendLevel == 0 {
			result.BendLevel = target
		}
		if len(result.Levels) > 1 && result.BendLevel == 0 {
			previous := result.Levels[len(result.Levels)-2]
			if level.JoinP99MS > previous.JoinP99MS*2 && level.JoinP99MS > 1000 || level.DeliveryPerSecond < previous.DeliveryPerSecond*.8 {
				result.BendLevel = target
			}
		}
	}
	result.Recommended = int(float64(result.MaxPassing) / 1.3)
	required := (result.AssumedPeak*130 + 99) / 100
	if result.MaxPassing < required {
		return result, fmt.Errorf("capacity did not prove 30%% headroom: max passing=%d required=%d", result.MaxPassing, required)
	}
	return result, nil
}
