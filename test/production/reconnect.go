package main

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type reconnectCycle struct {
	Cycle     int            `json:"cycle"`
	Attempts  int            `json:"attempts"`
	Successes int            `json:"successes"`
	Failures  int            `json:"failures"`
	Elapsed   float64        `json:"elapsed_seconds"`
	JoinP50MS float64        `json:"join_p50_ms"`
	JoinP95MS float64        `json:"join_p95_ms"`
	JoinP99MS float64        `json:"join_p99_ms"`
	Resources resourceSample `json:"resources"`
}

type reconnectResult struct {
	PeakConnections           int              `json:"peak_connections"`
	Cycles                    []reconnectCycle `json:"cycles"`
	PrivateAttempts           int              `json:"private_attempts"`
	PrivateSuccesses          int              `json:"private_successes"`
	PrivateJoinP99MS          float64          `json:"private_join_p99_ms"`
	PeakRealtimeDBConnections int              `json:"peak_realtime_db_connections"`
	ConfiguredPoolPerNode     int              `json:"configured_pool_per_node"`
}

func (r *runner) reconnectStorm(parent context.Context) (reconnectResult, error) {
	const peak = 1000
	result := reconnectResult{PeakConnections: peak, ConfiguredPoolPerNode: 10}
	obs := newObserver()
	for cycle := 1; cycle <= 3; cycle++ {
		ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
		clients := make([]*wsClient, peak)
		joins := make([]int64, peak)
		var failures atomic.Int64
		var wg sync.WaitGroup
		start := time.Now()
		startGate := make(chan struct{})
		for index := 0; index < peak; index++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				<-startGate
				client, joinDuration, err := r.joinClient(ctx, joinSpec{Tenant: capacityTenant, Node: index, Topic: "realtime:reconnect-storm", Token: r.serviceToken, Read: true}, obs)
				if err != nil {
					failures.Add(1)
					return
				}
				clients[index], joins[index] = client, joinDuration.Nanoseconds()
			}(index)
		}
		close(startGate)
		wg.Wait()
		cancel()
		values := joins[:0]
		for _, value := range joins {
			if value > 0 {
				values = append(values, value)
			}
		}
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		resourceCtx, resourceCancel := context.WithTimeout(parent, 15*time.Second)
		resources, _ := r.sampleResources(resourceCtx)
		resourceCancel()
		result.Cycles = append(result.Cycles, reconnectCycle{
			Cycle: cycle, Attempts: peak, Successes: len(values), Failures: int(failures.Load()), Elapsed: time.Since(start).Seconds(),
			JoinP50MS: durationPercentile(values, .50), JoinP95MS: durationPercentile(values, .95), JoinP99MS: durationPercentile(values, .99), Resources: resources,
		})
		closeClients(clients)
		time.Sleep(2 * time.Second)
	}

	// Force the tenant connection manager cold, then race many private joins on
	// one node. The observed realtime_connect count must stay within db_pool.
	status, body, err := r.request(parent, "POST", r.cfg.HTTPURLs[0]+"/api/tenants/"+hotTenant+"/shutdown", r.adminToken, nil)
	if err != nil || status != 204 {
		return result, fmt.Errorf("tenant shutdown: status=%d err=%v body=%s", status, err, body)
	}
	time.Sleep(time.Second)
	const privateAttempts = 100
	result.PrivateAttempts = privateAttempts
	privateCtx, privateCancel := context.WithTimeout(parent, 2*time.Minute)
	defer privateCancel()
	privateClients := make([]*wsClient, privateAttempts)
	privateJoins := make([]int64, privateAttempts)
	var privateWG sync.WaitGroup
	startGate := make(chan struct{})
	stopSample := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSample:
				return
			case <-ticker.C:
				var count int
				if r.db.QueryRow(privateCtx, `SELECT count(*)::int FROM pg_stat_activity WHERE application_name='realtime_connect'`).Scan(&count) == nil && count > result.PeakRealtimeDBConnections {
					result.PeakRealtimeDBConnections = count
				}
			}
		}
	}()
	for index := 0; index < privateAttempts; index++ {
		privateWG.Add(1)
		go func(index int) {
			defer privateWG.Done()
			<-startGate
			client, joinDuration, joinErr := r.joinClient(privateCtx, joinSpec{Tenant: hotTenant, Node: 0, Topic: "realtime:private:storm", Token: r.userToken, Private: true, Read: true}, obs)
			if joinErr == nil {
				privateClients[index], privateJoins[index] = client, joinDuration.Nanoseconds()
			}
		}(index)
	}
	close(startGate)
	privateWG.Wait()
	close(stopSample)
	defer closeClients(privateClients)
	values := privateJoins[:0]
	for _, value := range privateJoins {
		if value > 0 {
			values = append(values, value)
		}
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	result.PrivateSuccesses = len(values)
	result.PrivateJoinP99MS = durationPercentile(values, .99)
	for _, cycle := range result.Cycles {
		if cycle.Failures != 0 {
			return result, fmt.Errorf("reconnect cycle %d had %d failures", cycle.Cycle, cycle.Failures)
		}
	}
	if result.PrivateSuccesses != privateAttempts || result.PeakRealtimeDBConnections > result.ConfiguredPoolPerNode {
		return result, fmt.Errorf("tenant pool storm: successes=%d/%d peak connections=%d pool=%d", result.PrivateSuccesses, privateAttempts, result.PeakRealtimeDBConnections, result.ConfiguredPoolPerNode)
	}
	return result, nil
}
