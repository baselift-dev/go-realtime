package main

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type cdcFaultResult struct {
	LargeTransactionRows        int              `json:"large_transaction_rows"`
	ContinuousCommitted         int64            `json:"continuous_committed"`
	AcknowledgedRows            int              `json:"acknowledged_rows"`
	DeliveredUnique             int              `json:"delivered_unique"`
	DuplicateDeliveries         int              `json:"duplicate_deliveries"`
	MissingAcknowledged         int              `json:"missing_acknowledged"`
	AuthorizationFaultStart     time.Time        `json:"authorization_fault_start"`
	AuthorizationFaultEnd       time.Time        `json:"authorization_fault_end"`
	TerminatedTenantBackends    int64            `json:"terminated_tenant_backends"`
	NodeKillAt                  time.Time        `json:"node_kill_at"`
	NodeRestartAt               time.Time        `json:"node_restart_at"`
	DatabaseStopAt              time.Time        `json:"database_stop_at"`
	DatabaseRestartAt           time.Time        `json:"database_restart_at"`
	WriteFailuresDuringDBOutage int64            `json:"write_failures_during_database_outage"`
	RecoverySeconds             float64          `json:"recovery_seconds"`
	Start                       resourceSample   `json:"start"`
	Samples                     []resourceSample `json:"samples"`
	End                         resourceSample   `json:"end"`
	WALGrowthBytes              int64            `json:"wal_growth_bytes"`
	MaxSlotLagBytes             int64            `json:"max_slot_lag_bytes"`
	DeliveryLatency             observerSnapshot `json:"delivery_latency"`
}

func (r *runner) cdcFault(parent context.Context) (cdcFaultResult, error) {
	result := cdcFaultResult{LargeTransactionRows: 2000}
	ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
	defer cancel()
	if _, err := r.db.Exec(ctx, `TRUNCATE public.load_cdc`); err != nil {
		return result, err
	}
	obs := newObserver()
	changes := []map[string]any{{"event": "INSERT", "schema": "public", "table": "load_cdc"}}
	client, _, err := r.joinClient(ctx, joinSpec{Tenant: hotTenant, Node: 1, Topic: "realtime:cdc-fault", Token: r.userToken, PostgresChanges: changes, Read: true}, obs)
	if err != nil {
		return result, err
	}
	defer client.close()
	if _, err = client.await("system", 30*time.Second); err != nil {
		return result, fmt.Errorf("CDC ready: %w", err)
	}
	result.Start, _ = r.sampleResources(ctx)

	acked := map[string]struct{}{}
	var ackMu sync.Mutex
	var sequence atomic.Int64
	var continuous atomic.Int64
	var dbOutage atomic.Bool
	var outageFailures atomic.Int64
	var firstRecovered atomic.Int64
	writerCtx, writerCancel := context.WithCancel(ctx)
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-writerCtx.Done():
				return
			case <-ticker.C:
				seq := sequence.Add(1)
				id := time.Now().UnixNano()
				_, writeErr := r.db.Exec(writerCtx, `INSERT INTO public.load_cdc(id,owner,seq,sent_ns,payload) VALUES($1,$2,$3,$4,$5)`, id, loadUser, seq, strconv.FormatInt(time.Now().UnixNano(), 10), string(bytes.Repeat([]byte{'w'}, 1024)))
				if writeErr != nil {
					if dbOutage.Load() {
						outageFailures.Add(1)
					}
					continue
				}
				if dbOutage.Load() {
					firstRecovered.CompareAndSwap(0, time.Now().UnixNano())
				}
				ackMu.Lock()
				acked[strconv.FormatInt(id, 10)] = struct{}{}
				ackMu.Unlock()
				continuous.Add(1)
			}
		}
	}()

	// A committed multi-megabyte transaction exercises chunking and the rule
	// that only a complete transaction LSN is acknowledged.
	tx, err := r.db.Begin(ctx)
	if err != nil {
		writerCancel()
		writerWG.Wait()
		return result, err
	}
	largeIDs := make([]string, 0, result.LargeTransactionRows)
	for index := 0; index < result.LargeTransactionRows; index++ {
		seq := sequence.Add(1)
		id := time.Now().UnixNano() + int64(index)
		if _, err = tx.Exec(ctx, `INSERT INTO public.load_cdc(id,owner,seq,sent_ns,payload) VALUES($1,$2,$3,$4,$5)`, id, loadUser, seq, strconv.FormatInt(time.Now().UnixNano(), 10), string(bytes.Repeat([]byte{'L'}, 2048))); err != nil {
			tx.Rollback(ctx)
			writerCancel()
			writerWG.Wait()
			return result, err
		}
		largeIDs = append(largeIDs, strconv.FormatInt(id, 10))
	}
	if err = tx.Commit(ctx); err != nil {
		writerCancel()
		writerWG.Wait()
		return result, err
	}
	ackMu.Lock()
	for _, id := range largeIDs {
		acked[id] = struct{}{}
	}
	ackMu.Unlock()
	time.Sleep(5 * time.Second)
	if sample, sampleErr := r.sampleResources(ctx); sampleErr == nil {
		result.Samples = append(result.Samples, sample)
	}

	// Repeatedly terminate tenant-role sessions while writes continue. This
	// deterministically exercises the boundary that used to acknowledge WAL and
	// cluster events even when RLS authorization failed. The durable paths must
	// now replay every committed ID after the tenant pool reconnects.
	result.AuthorizationFaultStart = time.Now().UTC()
	authorizationFaultDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(authorizationFaultDeadline) {
		var terminated int64
		faultCtx, faultCancel := context.WithTimeout(ctx, 2*time.Second)
		faultErr := r.db.QueryRow(faultCtx, `SELECT count(*) FROM (
			SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE usename='supabase_realtime_admin' AND pid <> pg_backend_pid()
		) AS terminated`).Scan(&terminated)
		faultCancel()
		if faultErr != nil {
			writerCancel()
			writerWG.Wait()
			return result, fmt.Errorf("terminate tenant authorization backends: %w", faultErr)
		}
		result.TerminatedTenantBackends += terminated
		time.Sleep(50 * time.Millisecond)
	}
	result.AuthorizationFaultEnd = time.Now().UTC()
	time.Sleep(5 * time.Second)
	if result.TerminatedTenantBackends == 0 {
		writerCancel()
		writerWG.Wait()
		return result, fmt.Errorf("authorization fault did not terminate any tenant backends")
	}
	if sample, sampleErr := r.sampleResources(ctx); sampleErr == nil {
		result.Samples = append(result.Samples, sample)
	}

	result.NodeKillAt = time.Now().UTC()
	if err = r.docker(ctx, "kill", r.cfg.ComposeProject+"-realtime-a-1"); err != nil {
		writerCancel()
		writerWG.Wait()
		return result, err
	}
	time.Sleep(10 * time.Second)
	if sample, sampleErr := r.sampleResources(ctx); sampleErr == nil {
		result.Samples = append(result.Samples, sample)
	}
	if err = r.docker(ctx, "start", r.cfg.ComposeProject+"-realtime-a-1"); err != nil {
		writerCancel()
		writerWG.Wait()
		return result, err
	}
	result.NodeRestartAt = time.Now().UTC()
	if err = waitHTTP(ctx, r.cfg.HTTPURLs[0]+"/healthcheck"); err != nil {
		writerCancel()
		writerWG.Wait()
		return result, err
	}
	time.Sleep(5 * time.Second)

	result.DatabaseStopAt = time.Now().UTC()
	dbOutage.Store(true)
	if err = r.docker(ctx, "stop", "-t", "1", r.cfg.ComposeProject+"-postgres-1"); err != nil {
		writerCancel()
		writerWG.Wait()
		return result, err
	}
	time.Sleep(5 * time.Second)
	firstRecovered.Store(0)
	if err = r.docker(ctx, "start", r.cfg.ComposeProject+"-postgres-1"); err != nil {
		writerCancel()
		writerWG.Wait()
		return result, err
	}
	result.DatabaseRestartAt = time.Now().UTC()
	if err = waitPool(ctx, r.db, 60*time.Second); err != nil {
		writerCancel()
		writerWG.Wait()
		return result, err
	}
	deadline := time.Now().Add(60 * time.Second)
	for firstRecovered.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	dbOutage.Store(false)
	if recovered := firstRecovered.Load(); recovered > 0 {
		result.RecoverySeconds = time.Unix(0, recovered).Sub(result.DatabaseRestartAt).Seconds()
	}
	time.Sleep(20 * time.Second)
	writerCancel()
	writerWG.Wait()
	result.ContinuousCommitted = continuous.Load()
	result.WriteFailuresDuringDBOutage = outageFailures.Load()
	ackMu.Lock()
	result.AcknowledgedRows = len(acked)
	ackMu.Unlock()

	// Let at-least-once replay converge, then compare every successfully
	// committed ID rather than counting failed writes during the outage.
	deliveryDeadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deliveryDeadline) {
		counts := obs.cdcCounts()
		missing := 0
		ackMu.Lock()
		for id := range acked {
			if counts[id] == 0 {
				missing++
			}
		}
		ackMu.Unlock()
		if missing == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	counts := obs.cdcCounts()
	ackMu.Lock()
	for id := range acked {
		if counts[id] == 0 {
			result.MissingAcknowledged++
		}
	}
	ackMu.Unlock()
	for _, count := range counts {
		if count > 0 {
			result.DeliveredUnique++
		}
		if count > 1 {
			result.DuplicateDeliveries += count - 1
		}
	}
	result.DeliveryLatency = obs.snapshot()
	result.End, _ = r.sampleResources(ctx)
	result.WALGrowthBytes = result.End.WALBytes - result.Start.WALBytes
	allSamples := append(append([]resourceSample(nil), result.Samples...), result.Start, result.End)
	for _, sample := range allSamples {
		if sample.SlotLagBytes > result.MaxSlotLagBytes {
			result.MaxSlotLagBytes = sample.SlotLagBytes
		}
	}
	if result.MissingAcknowledged != 0 {
		return result, fmt.Errorf("CDC lost %d acknowledged rows", result.MissingAcknowledged)
	}
	if result.WriteFailuresDuringDBOutage == 0 || result.RecoverySeconds <= 0 {
		return result, fmt.Errorf("database outage was not observed or did not recover: failures=%d recovery=%.3fs", result.WriteFailuresDuringDBOutage, result.RecoverySeconds)
	}
	return result, nil
}

func (r *runner) docker(ctx context.Context, args ...string) error {
	command := exec.CommandContext(ctx, "docker", args...)
	raw, err := command.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker %v: %w: %s", args, err, raw)
	}
	return nil
}

func waitPool(ctx context.Context, pool interface{ Ping(context.Context) error }, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		last = pool.Ping(pingCtx)
		cancel()
		if last == nil {
			return nil
		}
		time.Sleep(250 * time.Millisecond)
	}
	return fmt.Errorf("database did not recover: %w", last)
}

func sortedKeys(values map[string]struct{}) []string {
	out := make([]string, 0, len(values))
	for key := range values {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
