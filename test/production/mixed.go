package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type mixedResult struct {
	Duration               string             `json:"duration"`
	WebSocketClients       int                `json:"websocket_clients"`
	JSONSent               int64              `json:"json_sent"`
	BinarySent             int64              `json:"binary_sent"`
	PrivateSent            int64              `json:"private_sent"`
	PresenceSent           int64              `json:"presence_sent"`
	CDCInserted            int64              `json:"cdc_inserted"`
	CDCExpected            int                `json:"cdc_expected"`
	CDCMissingCounts       []int              `json:"cdc_missing_counts"`
	CDCMissingIDs          [][]string         `json:"cdc_missing_ids,omitempty"`
	ReconnectAttempts      int64              `json:"reconnect_attempts"`
	ReconnectSuccess       int64              `json:"reconnect_success"`
	LongPollCycles         int64              `json:"long_poll_cycles"`
	OperationErrors        int64              `json:"operation_errors"`
	OperationErrorCounts   map[string]int64   `json:"operation_error_counts,omitempty"`
	OperationErrorExamples map[string]string  `json:"operation_error_examples,omitempty"`
	Observed               observerSnapshot   `json:"observed"`
	CDCSubscribers         []observerSnapshot `json:"cdc_subscribers"`
	Samples                []resourceSample   `json:"resource_samples"`
	RSSGrowthBytes         float64            `json:"rss_growth_bytes"`
	GoroutineGrowth        float64            `json:"goroutine_growth"`
	DBConnectionGrowth     int                `json:"db_connection_growth"`
	Stability              *soakStability     `json:"stability,omitempty"`
}

type operationErrorRecorder struct {
	total    atomic.Int64
	mu       sync.Mutex
	counts   map[string]int64
	examples map[string]string
}

func (r *operationErrorRecorder) add(stage string, err error) {
	r.total.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counts == nil {
		r.counts = make(map[string]int64)
		r.examples = make(map[string]string)
	}
	r.counts[stage]++
	if _, exists := r.examples[stage]; !exists && err != nil {
		r.examples[stage] = err.Error()
	}
}

func (r *operationErrorRecorder) snapshot() (int64, map[string]int64, map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := make(map[string]int64, len(r.counts))
	for stage, count := range r.counts {
		counts[stage] = count
	}
	examples := make(map[string]string, len(r.examples))
	for stage, example := range r.examples {
		examples[stage] = example
	}
	return r.total.Load(), counts, examples
}

func (r *runner) mixed(parent context.Context, duration time.Duration, soak bool) (mixedResult, error) {
	ctx, cancel := context.WithTimeout(parent, duration)
	defer cancel()
	result := mixedResult{Duration: duration.String()}
	obs := newObserver()
	var clients []*wsClient
	defer closeClients(clients)

	connectWithObserver := func(spec joinSpec, observer *observer) (*wsClient, error) {
		joinCtx, joinCancel := context.WithTimeout(parent, 30*time.Second)
		defer joinCancel()
		client, _, err := r.joinClient(joinCtx, spec, observer)
		if err == nil {
			clients = append(clients, client)
		}
		return client, err
	}
	connect := func(spec joinSpec) (*wsClient, error) { return connectWithObserver(spec, obs) }

	var publicClients, privateClients, presenceClients, cdcClients []*wsClient
	for index := 0; index < 30; index++ {
		client, err := connect(joinSpec{Tenant: hotTenant, Node: index, Topic: "realtime:mixed-hot", Token: r.serviceToken, Read: true})
		if err != nil {
			return result, fmt.Errorf("mixed public join %d: %w", index, err)
		}
		publicClients = append(publicClients, client)
	}
	for index := 0; index < 10; index++ {
		client, err := connect(joinSpec{Tenant: hotTenant, Node: index, Topic: "realtime:private:mixed", Token: r.userToken, Private: true, Read: true})
		if err != nil {
			return result, fmt.Errorf("mixed private join %d: %w", index, err)
		}
		privateClients = append(privateClients, client)
	}
	for index := 0; index < 5; index++ {
		client, err := connect(joinSpec{Tenant: hotTenant, Node: index, Topic: "realtime:mixed-presence", Token: r.serviceToken, Presence: true, PresenceKey: fmt.Sprintf("presence-%d", index), Read: true})
		if err != nil {
			return result, fmt.Errorf("mixed presence join %d: %w", index, err)
		}
		presenceClients = append(presenceClients, client)
	}
	changes := []map[string]any{{"event": "INSERT", "schema": "public", "table": "load_cdc"}}
	cdcObservers := []*observer{newObserver(), newObserver()}
	for index := 0; index < 2; index++ {
		client, err := connectWithObserver(joinSpec{Tenant: hotTenant, Node: index, Topic: "realtime:mixed-cdc", Token: r.userToken, PostgresChanges: changes, Read: true}, cdcObservers[index])
		if err != nil {
			return result, fmt.Errorf("mixed CDC join %d: %w", index, err)
		}
		if _, err = client.await("system", 30*time.Second); err != nil {
			return result, fmt.Errorf("mixed CDC ready %d: %w", index, err)
		}
		cdcClients = append(cdcClients, client)
	}
	type lowPair struct {
		publisher, reader *wsClient
		topic             string
	}
	var lowPairs []lowPair
	for index := 0; index < lowTenantCount; index++ {
		tenant := fmt.Sprintf("load-low-%02d", index)
		topic := fmt.Sprintf("realtime:low-%02d", index)
		publisher, err := connect(joinSpec{Tenant: tenant, Node: index, Topic: topic, Token: r.serviceToken, Read: true})
		if err != nil {
			return result, fmt.Errorf("mixed low publisher %d: %w", index, err)
		}
		reader, err := connect(joinSpec{Tenant: tenant, Node: index + 1, Topic: topic, Token: r.serviceToken, Read: true})
		if err != nil {
			return result, fmt.Errorf("mixed low reader %d: %w", index, err)
		}
		lowPairs = append(lowPairs, lowPair{publisher, reader, topic})
	}
	result.WebSocketClients = len(clients)

	var operationErrors operationErrorRecorder
	var jsonSent, binarySent, privateSent, presenceSent, cdcInserted atomic.Int64
	var reconnectAttempts, reconnectSuccess, longPollCycles atomic.Int64
	var wg sync.WaitGroup
	runTicker := func(period time.Duration, operation func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(period)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					operation()
				}
			}
		}()
	}

	var publicSeq atomic.Int64
	publicPeriod := 20 * time.Millisecond
	if soak {
		publicPeriod = 100 * time.Millisecond
	}
	runTicker(publicPeriod, func() {
		seq := publicSeq.Add(1)
		sent := time.Now().UnixNano()
		if seq%5 == 0 {
			payload := make([]byte, 8+64+(seq%4)*1024)
			binary.BigEndian.PutUint64(payload[:8], uint64(sent))
			raw, err := encodeUserBroadcast("mixed", strconv.FormatInt(seq, 10), "realtime:mixed-hot", "mixed-binary", payload)
			if err == nil {
				err = publicClients[0].writeBinary(raw)
			}
			if err != nil {
				operationErrors.add("public_binary_broadcast", err)
			} else {
				binarySent.Add(1)
			}
			return
		}
		padding := string(bytes.Repeat([]byte{'x'}, int(64+(seq%4)*1024)))
		body := map[string]any{"type": "broadcast", "event": "mixed-json", "payload": map[string]any{"seq": seq, "sent_ns": strconv.FormatInt(sent, 10), "padding": padding}}
		if err := publicClients[0].write([]any{"mixed", nil, "realtime:mixed-hot", "broadcast", body}); err != nil {
			operationErrors.add("public_json_broadcast", err)
		} else {
			jsonSent.Add(1)
		}
	})

	runTicker(50*time.Millisecond, func() {
		seq := privateSent.Load() + 1
		body := map[string]any{"type": "broadcast", "event": "private", "payload": map[string]any{"seq": seq, "sent_ns": strconv.FormatInt(time.Now().UnixNano(), 10)}}
		if err := privateClients[0].write([]any{"private", nil, "realtime:private:mixed", "broadcast", body}); err != nil {
			operationErrors.add("private_broadcast", err)
		} else {
			privateSent.Add(1)
		}
	})

	var presenceSeq atomic.Int64
	runTicker(200*time.Millisecond, func() {
		seq := presenceSeq.Add(1)
		client := presenceClients[int(seq)%len(presenceClients)]
		events := []string{"track", "update", "untrack"}
		event := events[int(seq)%len(events)]
		payload := map[string]any{"type": "presence", "event": event, "payload": map[string]any{"seq": seq, "online_at": time.Now().Unix()}}
		if err := client.write([]any{"presence", nil, "realtime:mixed-presence", "presence", payload}); err != nil {
			operationErrors.add("presence", err)
		} else {
			presenceSent.Add(1)
		}
	})

	var cdcSeq atomic.Int64
	cdcExpected := make([]string, 0, int(duration/time.Second)+1)
	cdcPeriod := 200 * time.Millisecond
	if soak {
		cdcPeriod = time.Second
	}
	if r.cfg.CDCInterval > 0 {
		cdcPeriod = r.cfg.CDCInterval
	}
	runTicker(cdcPeriod, func() {
		seq := cdcSeq.Add(1)
		id := time.Now().UnixNano()
		_, err := r.db.Exec(ctx, `INSERT INTO public.load_cdc(id,owner,seq,sent_ns,payload) VALUES($1,$2,$3,$4,$5)`, id, loadUser, seq, strconv.FormatInt(time.Now().UnixNano(), 10), string(bytes.Repeat([]byte{'c'}, 1024)))
		if err != nil {
			operationErrors.add("cdc_insert", err)
		} else {
			cdcExpected = append(cdcExpected, strconv.FormatInt(id, 10))
			cdcInserted.Add(1)
		}
	})

	runTicker(time.Second, func() {
		for index, pair := range lowPairs {
			body := map[string]any{"type": "broadcast", "event": "low", "payload": map[string]any{"tenant": index, "sent_ns": strconv.FormatInt(time.Now().UnixNano(), 10)}}
			if err := pair.publisher.write([]any{"low", nil, pair.topic, "broadcast", body}); err != nil {
				operationErrors.add("low_tenant_broadcast", err)
			} else {
				jsonSent.Add(1)
			}
		}
	})

	runTicker(15*time.Second, func() {
		payload := map[string]any{"access_token": r.serviceToken}
		if err := publicClients[1].write([]any{"mixed", nil, "realtime:mixed-hot", "access_token", payload}); err != nil {
			operationErrors.add("jwt_refresh", err)
		}
	})

	runTicker(2*time.Second, func() {
		reconnectAttempts.Add(1)
		joinCtx, joinCancel := context.WithTimeout(context.Background(), 10*time.Second)
		client, _, err := r.joinClient(joinCtx, joinSpec{Tenant: "load-low-00", Node: int(reconnectAttempts.Load()), Topic: "realtime:reconnect-mixed", Token: r.serviceToken, Read: true}, obs)
		joinCancel()
		if err != nil {
			operationErrors.add("reconnect", err)
			return
		}
		reconnectSuccess.Add(1)
		client.close()
	})

	runTicker(10*time.Second, func() {
		lpCtx, lpCancel := context.WithTimeout(context.Background(), 20*time.Second)
		err := r.exerciseLongPoll(lpCtx)
		lpCancel()
		if err != nil {
			operationErrors.add("long_poll", err)
		} else {
			longPollCycles.Add(1)
		}
	})

	initial, _ := r.sampleResources(parent)
	result.Samples = append(result.Samples, initial)
	samplePeriod := 5 * time.Second
	if soak {
		samplePeriod = time.Minute
	}
	runTicker(samplePeriod, func() {
		sampleCtx, sampleCancel := context.WithTimeout(context.Background(), 15*time.Second)
		sample, err := r.sampleResources(sampleCtx)
		sampleCancel()
		if err != nil {
			operationErrors.add("resource_sample", err)
			return
		}
		result.Samples = append(result.Samples, sample)
		if soak && r.cfg.Output != "" {
			_ = appendJSONLine(r.cfg.Output+".checkpoints.jsonl", sample)
		}
	})

	<-ctx.Done()
	wg.Wait()
	// Commit one final barrier after all periodic writers have stopped. Seeing
	// this ID proves that each ordered WebSocket stream has drained through the
	// end of the workload; exact expected-ID comparison below still detects any
	// earlier rate-limit, authorization, relay, or queue gap.
	barrierID := time.Now().UnixNano()
	barrierCtx, barrierCancel := context.WithTimeout(parent, 30*time.Second)
	_, barrierErr := r.db.Exec(barrierCtx, `INSERT INTO public.load_cdc(id,owner,seq,sent_ns,payload) VALUES($1,$2,$3,$4,$5)`,
		barrierID, loadUser, cdcSeq.Add(1), strconv.FormatInt(time.Now().UnixNano(), 10), "soak-drain-barrier")
	barrierCancel()
	if barrierErr != nil {
		operationErrors.add("cdc_barrier_insert", barrierErr)
	} else {
		cdcExpected = append(cdcExpected, strconv.FormatInt(barrierID, 10))
		cdcInserted.Add(1)
	}
	// Each CDC subscriber must independently observe every committed row. A
	// shared observer would incorrectly label healthy cross-node fan-out as
	// duplicate delivery and could hide that one subscriber missed most rows.
	cdcDeadline := time.Now().Add(time.Minute)
	for time.Now().Before(cdcDeadline) {
		complete := true
		for _, cdcObserver := range cdcObservers {
			if barrierErr == nil && !cdcObserver.hasCDCID(strconv.FormatInt(barrierID, 10)) {
				complete = false
				break
			}
		}
		if complete {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	final, _ := r.sampleResources(parent)
	result.Samples = append(result.Samples, final)
	result.JSONSent, result.BinarySent, result.PrivateSent = jsonSent.Load(), binarySent.Load(), privateSent.Load()
	result.PresenceSent, result.CDCInserted = presenceSent.Load(), cdcInserted.Load()
	result.CDCExpected = len(cdcExpected)
	result.ReconnectAttempts, result.ReconnectSuccess = reconnectAttempts.Load(), reconnectSuccess.Load()
	result.LongPollCycles = longPollCycles.Load()
	result.OperationErrors, result.OperationErrorCounts, result.OperationErrorExamples = operationErrors.snapshot()
	result.Observed = obs.snapshot()
	for _, cdcObserver := range cdcObservers {
		result.CDCSubscribers = append(result.CDCSubscribers, cdcObserver.snapshot())
		missing := missingCDCIDs(cdcExpected, cdcObserver.cdcCounts())
		result.CDCMissingCounts = append(result.CDCMissingCounts, len(missing))
		if len(missing) > 20 {
			missing = missing[:20]
		}
		result.CDCMissingIDs = append(result.CDCMissingIDs, missing)
	}
	if len(result.Samples) >= 2 {
		result.RSSGrowthBytes = sumRSS(result.Samples[len(result.Samples)-1]) - sumRSS(result.Samples[0])
		result.DBConnectionGrowth = result.Samples[len(result.Samples)-1].DatabaseConnections - result.Samples[0].DatabaseConnections
		var firstG, lastG float64
		for _, node := range result.Samples[0].Nodes {
			firstG += node.Goroutines
		}
		for _, node := range result.Samples[len(result.Samples)-1].Nodes {
			lastG += node.Goroutines
		}
		result.GoroutineGrowth = lastG - firstG
	}
	if soak {
		stability := analyzeSoak(result.Samples, duration)
		result.Stability = &stability
	}
	cdcComplete := len(result.CDCSubscribers) == len(cdcObservers)
	for _, count := range result.CDCMissingCounts {
		cdcComplete = cdcComplete && count == 0
	}
	if result.OperationErrors > 0 || result.Observed.Events["broadcast"] == 0 || result.Observed.Events["binary_broadcast"] == 0 || result.Observed.Events["presence_diff"] == 0 || !cdcComplete {
		return result, fmt.Errorf("mixed workload incomplete: errors=%d error_counts=%v events=%v cdc_inserted=%d cdc_missing=%v subscribers=%v", result.OperationErrors, result.OperationErrorCounts, result.Observed.Events, result.CDCInserted, result.CDCMissingCounts, result.CDCSubscribers)
	}
	if result.Stability != nil && result.Stability.Evaluated && !result.Stability.Passed {
		return result, fmt.Errorf("soak stability failed: %v", result.Stability.Violations)
	}
	return result, nil
}

func missingCDCIDs(expected []string, counts map[string]int) []string {
	missing := make([]string, 0)
	for _, id := range expected {
		if counts[id] == 0 {
			missing = append(missing, id)
		}
	}
	return missing
}

type longPollResponse struct {
	Status   int      `json:"status"`
	Token    string   `json:"token"`
	Messages []string `json:"messages"`
}

func (r *runner) exerciseLongPoll(ctx context.Context) error {
	base := tenantEndpoint(r.cfg.HTTPURLs[0], "load-low-00")
	endpoint := base + "/socket/longpoll?vsn=2.0.0&apikey=" + r.serviceToken
	request := func(method, target string, raw []byte) (longPollResponse, error) {
		req, _ := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(raw))
		if raw != nil {
			req.Header.Set("content-type", "application/x-ndjson")
		}
		response, err := r.httpClient.Do(req)
		if err != nil {
			return longPollResponse{}, err
		}
		defer response.Body.Close()
		var payload longPollResponse
		err = json.NewDecoder(response.Body).Decode(&payload)
		return payload, err
	}
	opened, err := request(http.MethodGet, endpoint, nil)
	if err != nil || opened.Token == "" {
		return fmt.Errorf("long-poll open: %w", err)
	}
	endpoint += "&token=" + opened.Token
	topic := "realtime:mixed-longpoll"
	join, _ := json.Marshal([]any{"lp", "lp", topic, "phx_join", map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": true, "ack": true}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{}}}})
	if response, postErr := request(http.MethodPost, endpoint, join); postErr != nil || response.Status != http.StatusOK {
		return fmt.Errorf("long-poll join: %v %#v", postErr, response)
	}
	if response, pollErr := request(http.MethodGet, endpoint, nil); pollErr != nil || response.Status != http.StatusOK {
		return fmt.Errorf("long-poll poll join: %v %#v", pollErr, response)
	}
	broadcast, _ := json.Marshal([]any{"lp", "lp-b", topic, "broadcast", map[string]any{"type": "broadcast", "event": "mixed-longpoll", "payload": map[string]any{"sent_ns": strconv.FormatInt(time.Now().UnixNano(), 10)}}})
	if response, postErr := request(http.MethodPost, endpoint, broadcast); postErr != nil || response.Status != http.StatusOK {
		return fmt.Errorf("long-poll broadcast: %v %#v", postErr, response)
	}
	response, err := request(http.MethodGet, endpoint, nil)
	if err != nil || response.Status != http.StatusOK || len(response.Messages) == 0 {
		return fmt.Errorf("long-poll delivery: %v %#v", err, response)
	}
	return nil
}

func appendJSONLine(path string, value any) error {
	if err := os.MkdirAll(filepathDir(path), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = file.Write(append(raw, '\n'))
	return err
}

func filepathDir(path string) string {
	for index := len(path) - 1; index >= 0; index-- {
		if path[index] == '/' {
			return path[:index]
		}
	}
	return "."
}
