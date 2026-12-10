package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type slowConsumerResult struct {
	MessagesSent           int64          `json:"messages_sent"`
	HealthyConsumers       int            `json:"healthy_consumers"`
	ExpectedHealthy        int64          `json:"expected_healthy_deliveries"`
	HealthyDeliveries      int64          `json:"healthy_deliveries"`
	HealthyDeliveryRatio   float64        `json:"healthy_delivery_ratio"`
	QueueFullErrors        float64        `json:"queue_full_errors"`
	SlowConnectionRetained bool           `json:"slow_connection_retained"`
	SlowConnectionClosed   bool           `json:"slow_connection_closed"`
	ConnectionCloseAfterMS float64        `json:"connection_close_after_ms,omitempty"`
	PostOverflowObservedMS float64        `json:"post_overflow_observed_ms"`
	HealthRequests         int64          `json:"health_requests"`
	HealthFailures         int64          `json:"health_failures"`
	PeakRSSBytes           float64        `json:"peak_rss_bytes"`
	Start                  resourceSample `json:"start"`
	End                    resourceSample `json:"end"`
}

func (r *runner) slowConsumer(parent context.Context) (slowConsumerResult, error) {
	result := slowConsumerResult{HealthyConsumers: 6}
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	healthyObserver := newObserver()
	clients := make([]*wsClient, 0, result.HealthyConsumers+2)
	defer closeClients(clients)
	publisher, _, err := r.joinClient(ctx, joinSpec{Tenant: capacityTenant, Node: 1, Topic: "realtime:slow-consumer", Token: r.serviceToken, Read: true}, healthyObserver)
	if err != nil {
		return result, err
	}
	clients = append(clients, publisher)
	for index := 0; index < result.HealthyConsumers; index++ {
		client, _, joinErr := r.joinClient(ctx, joinSpec{Tenant: capacityTenant, Node: index, Topic: "realtime:slow-consumer", Token: r.serviceToken, Read: true}, healthyObserver)
		if joinErr != nil {
			return result, joinErr
		}
		clients = append(clients, client)
	}
	slow, _, err := r.joinClient(ctx, joinSpec{Tenant: capacityTenant, Node: 0, Topic: "realtime:slow-consumer", Token: r.serviceToken, Read: false}, nil)
	if err != nil {
		return result, err
	}
	clients = append(clients, slow)
	result.Start, _ = r.sampleResources(ctx)
	baselineEvents := healthyObserver.snapshot().Events["broadcast"]
	baselineQueue := sumQueueErrors(result.Start)

	var healthRequests, healthFailures atomic.Int64
	stopHealth := make(chan struct{})
	var healthWG sync.WaitGroup
	healthWG.Add(1)
	go func() {
		defer healthWG.Done()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopHealth:
				return
			case <-ticker.C:
				for _, endpoint := range r.cfg.HTTPURLs {
					healthRequests.Add(1)
					requestCtx, requestCancel := context.WithTimeout(context.Background(), 2*time.Second)
					status, _, requestErr := r.request(requestCtx, "GET", endpoint+"/healthcheck", "", nil)
					requestCancel()
					if requestErr != nil || status != 200 {
						healthFailures.Add(1)
					}
				}
			}
		}
	}()

	peakRSS := sumRSS(result.Start)
	var firstQueueFull time.Time
	for batch := 0; batch < 200; batch++ {
		for index := 0; index < 25; index++ {
			seq := result.MessagesSent + 1
			body := map[string]any{"type": "broadcast", "event": "slow", "payload": map[string]any{
				"seq": seq, "sent_ns": strconv.FormatInt(time.Now().UnixNano(), 10), "padding": strings.Repeat("s", 64*1024),
			}}
			if err = publisher.write([]any{"slow", nil, "realtime:slow-consumer", "broadcast", body}); err != nil {
				close(stopHealth)
				healthWG.Wait()
				return result, fmt.Errorf("slow-consumer send: %w", err)
			}
			result.MessagesSent++
			time.Sleep(5 * time.Millisecond)
		}
		// Keep the healthy readers caught up so this measures isolation of one
		// non-reading socket, not aggregate node saturation.
		expectedSoFar := result.MessagesSent * int64(result.HealthyConsumers)
		catchupDeadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(catchupDeadline) && healthyObserver.snapshot().Events["broadcast"]-baselineEvents < expectedSoFar {
			time.Sleep(5 * time.Millisecond)
		}
		sample, sampleErr := r.sampleResources(ctx)
		if sampleErr == nil {
			if rss := sumRSS(sample); rss > peakRSS {
				peakRSS = rss
			}
			if sumQueueErrors(sample)-baselineQueue > 0 && firstQueueFull.IsZero() {
				firstQueueFull = time.Now()
			}
			var connected float64
			for _, node := range sample.Nodes {
				connected += node.ConnectedClients
			}
			if !firstQueueFull.IsZero() && int(connected) <= result.HealthyConsumers+1 {
				result.SlowConnectionClosed = true
				result.ConnectionCloseAfterMS = float64(time.Since(firstQueueFull)) / float64(time.Millisecond)
				break
			}
			if !firstQueueFull.IsZero() && time.Since(firstQueueFull) >= 12*time.Second {
				break
			}
		}
	}
	if !firstQueueFull.IsZero() {
		result.PostOverflowObservedMS = float64(time.Since(firstQueueFull)) / float64(time.Millisecond)
	}
	result.ExpectedHealthy = result.MessagesSent * int64(result.HealthyConsumers)
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		result.HealthyDeliveries = healthyObserver.snapshot().Events["broadcast"] - baselineEvents
		if result.HealthyDeliveries >= result.ExpectedHealthy {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	close(stopHealth)
	healthWG.Wait()
	result.HealthRequests, result.HealthFailures = healthRequests.Load(), healthFailures.Load()
	result.End, _ = r.sampleResources(ctx)
	result.QueueFullErrors = sumQueueErrors(result.End) - baselineQueue
	result.PeakRSSBytes = peakRSS
	if result.ExpectedHealthy > 0 {
		result.HealthyDeliveryRatio = float64(result.HealthyDeliveries) / float64(result.ExpectedHealthy)
	}
	var connected float64
	for _, node := range result.End.Nodes {
		connected += node.ConnectedClients
	}
	result.SlowConnectionRetained = int(connected) >= result.HealthyConsumers+2
	if result.QueueFullErrors <= 0 {
		return result, fmt.Errorf("slow consumer did not fill the outbound queue after %d messages", result.MessagesSent)
	}
	if result.HealthFailures != 0 || result.HealthyDeliveryRatio < .99 {
		return result, fmt.Errorf("slow consumer affected healthy traffic: health failures=%d delivery ratio=%.4f", result.HealthFailures, result.HealthyDeliveryRatio)
	}
	return result, nil
}
