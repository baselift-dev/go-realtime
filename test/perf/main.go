package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
)

type result struct {
	Target             string  `json:"target"`
	Clients            int     `json:"clients"`
	Messages           int     `json:"messages"`
	ExpectedDeliveries int64   `json:"expected_deliveries"`
	Delivered          int64   `json:"delivered"`
	JoinMilliseconds   float64 `json:"join_ms"`
	ElapsedSeconds     float64 `json:"elapsed_seconds"`
	IngressPerSecond   float64 `json:"ingress_per_second"`
	DeliveriesPerSec   float64 `json:"deliveries_per_second"`
	P50Milliseconds    float64 `json:"p50_ms"`
	P95Milliseconds    float64 `json:"p95_ms"`
	P99Milliseconds    float64 `json:"p99_ms"`
	Failures           int64   `json:"failures"`
}

func main() {
	clients := flag.Int("clients", 20, "total clients, including one publisher")
	messages := flag.Int("messages", 2000, "broadcast messages sent by the publisher")
	payloadBytes := flag.Int("payload-bytes", 64, "approximate padding bytes in each payload")
	timeout := flag.Duration("timeout", 45*time.Second, "delivery timeout")
	flag.Parse()
	if *clients < 2 || *messages < 1 || *payloadBytes < 0 {
		fmt.Fprintln(os.Stderr, "clients must be >=2, messages >=1, payload-bytes >=0")
		os.Exit(2)
	}
	res, err := run(*clients, *messages, *payloadBytes, *timeout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "BENCH FAILED:", err)
		os.Exit(1)
	}
	raw, _ := json.Marshal(res)
	fmt.Println(string(raw))
}

func run(clientCount, messageCount, payloadBytes int, timeout time.Duration) (result, error) {
	wsURLs := benchmarkURLs()
	secret := env("TENANT_JWT_SECRET", "dev-secret")
	token, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"role": "service_role", "sub": "perf", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(secret))
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := provisionTenantForPerf(ctx); err != nil {
		return result{}, err
	}
	topic := "realtime:perf-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	connections := make([]*websocket.Conn, 0, clientCount)
	joinStarted := time.Now()
	for i := 0; i < clientCount; i++ {
		wsURL := wsURLs[i%len(wsURLs)]
		conn, _, err := websocket.Dial(ctx, wsURL+"?vsn=2.0.0&apikey="+token, nil)
		if err != nil {
			closeAll(connections)
			return result{}, fmt.Errorf("dial client %d: %w", i, err)
		}
		connections = append(connections, conn)
		ref := strconv.Itoa(i + 1)
		join := []any{ref, ref, topic, "phx_join", map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"ack": false, "self": false}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{}}}}
		if err := write(conn, join); err != nil {
			closeAll(connections)
			return result{}, fmt.Errorf("join client %d: %w", i, err)
		}
		if err := awaitReply(ctx, conn); err != nil {
			closeAll(connections)
			return result{}, fmt.Errorf("join reply client %d: %w", i, err)
		}
	}
	joinDuration := time.Since(joinStarted)
	defer closeAll(connections)

	latencies := make(chan int64, messageCount*(clientCount-1))
	errCh := make(chan error, clientCount-1)
	var delivered atomic.Int64
	var readers sync.WaitGroup
	for i := 1; i < len(connections); i++ {
		readers.Add(1)
		go func(index int, conn *websocket.Conn) {
			defer readers.Done()
			for n := 0; n < messageCount; {
				_, raw, err := conn.Read(ctx)
				if err != nil {
					errCh <- fmt.Errorf("reader %d after %d messages: %w", index, n, err)
					return
				}
				var frame []json.RawMessage
				if json.Unmarshal(raw, &frame) != nil || len(frame) != 5 {
					continue
				}
				var event string
				_ = json.Unmarshal(frame[3], &event)
				if event != "broadcast" {
					continue
				}
				var body struct {
					Payload struct {
						Sent string `json:"sent"`
					} `json:"payload"`
				}
				if json.Unmarshal(frame[4], &body) != nil || body.Payload.Sent == "" {
					continue
				}
				sent, err := strconv.ParseInt(body.Payload.Sent, 10, 64)
				if err != nil {
					continue
				}
				latencies <- time.Now().UnixNano() - sent
				delivered.Add(1)
				n++
			}
		}(i, connections[i])
	}

	padding := strings.Repeat("x", payloadBytes)
	started := time.Now()
	for i := 0; i < messageCount; i++ {
		body := map[string]any{"type": "broadcast", "event": "bench", "payload": map[string]any{"seq": i, "sent": strconv.FormatInt(time.Now().UnixNano(), 10), "padding": padding}}
		if err := write(connections[0], []any{"1", nil, topic, "broadcast", body}); err != nil {
			return result{}, fmt.Errorf("send %d: %w", i, err)
		}
	}
	done := make(chan struct{})
	go func() { readers.Wait(); close(done) }()
	select {
	case <-done:
	case err := <-errCh:
		return result{}, err
	case <-ctx.Done():
		return result{}, fmt.Errorf("timed out with %d/%d deliveries", delivered.Load(), int64(messageCount*(clientCount-1)))
	}
	elapsed := time.Since(started)
	close(latencies)
	values := make([]int64, 0, len(latencies))
	for value := range latencies {
		values = append(values, value)
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	expected := int64(messageCount * (clientCount - 1))
	return result{
		Target: strings.Join(wsURLs, ","), Clients: clientCount, Messages: messageCount, ExpectedDeliveries: expected, Delivered: delivered.Load(),
		JoinMilliseconds: float64(joinDuration.Microseconds()) / 1000, ElapsedSeconds: elapsed.Seconds(),
		IngressPerSecond: float64(messageCount) / elapsed.Seconds(), DeliveriesPerSec: float64(delivered.Load()) / elapsed.Seconds(),
		P50Milliseconds: percentile(values, 0.50), P95Milliseconds: percentile(values, 0.95), P99Milliseconds: percentile(values, 0.99),
		Failures: expected - delivered.Load(),
	}, nil
}

func provisionTenantForPerf(ctx context.Context) error {
	if env("PERF_PROVISION_TENANT", "false") != "true" {
		return nil
	}
	adminURL := strings.TrimRight(env("REALTIME_ADMIN_URL", ""), "/")
	if adminURL == "" {
		return fmt.Errorf("REALTIME_ADMIN_URL is required when PERF_PROVISION_TENANT=true")
	}
	adminSecret := env("ADMIN_JWT_SECRET", "super-secret-jwt-token-with-at-least-32-characters-long")
	tenantSecret := env("TENANT_JWT_SECRET", "dev-secret")
	adminToken, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"role": "authenticated", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(adminSecret))
	if err != nil {
		return fmt.Errorf("sign native perf admin token: %w", err)
	}
	readyDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(readyDeadline) {
		status, _, healthErr := perfAdminRequest(ctx, http.MethodGet, adminURL+"/healthcheck", "", nil)
		if healthErr == nil && status == http.StatusOK {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if time.Now().After(readyDeadline) {
		return fmt.Errorf("native perf admin endpoint did not become ready")
	}
	settings := map[string]any{
		"region":           "local",
		"db_host":          env("PERF_TENANT_DB_HOST", "postgres"),
		"db_port":          env("PERF_TENANT_DB_PORT", "5432"),
		"db_name":          env("PERF_TENANT_DB_NAME", "postgres"),
		"db_user":          env("PERF_TENANT_DB_USER", "postgres"),
		"db_password":      env("PERF_TENANT_DB_PASSWORD", "postgres"),
		"db_user_realtime": env("PERF_TENANT_DB_REALTIME_USER", "supabase_realtime_admin"),
		"db_pass_realtime": env("PERF_TENANT_DB_REALTIME_PASSWORD", "postgres"),
		"ssl_enforced":     false,
		"publication":      "supabase_realtime",
		"slot_name":        "perf_native_slot",
		"poll_max_changes": 1000,
		"db_queue_target":  1000,
	}
	body := map[string]any{"tenant": map[string]any{
		"external_id":            "tenant-one",
		"jwt_secret":             tenantSecret,
		"max_events_per_second":  100000,
		"max_joins_per_second":   100000,
		"max_payload_size_in_kb": 3000,
		"max_concurrent_users":   1000,
		"extensions":             []any{map[string]any{"type": "postgres_cdc_rls", "settings": settings}},
	}}
	status, raw, err := perfAdminRequest(ctx, http.MethodPost, adminURL+"/api/tenants", adminToken, body)
	if err != nil || (status != http.StatusOK && status != http.StatusCreated) {
		return fmt.Errorf("native perf tenant provisioning: status=%d err=%v body=%s", status, err, raw)
	}
	status, raw, err = perfAdminRequest(ctx, http.MethodPost, adminURL+"/api/tenants/tenant-one/reload", adminToken, nil)
	if err != nil || status != http.StatusNoContent {
		return fmt.Errorf("native perf tenant reload: status=%d err=%v body=%s", status, err, raw)
	}
	deadline := time.Now().Add(15 * time.Second)
	var last []byte
	for time.Now().Before(deadline) {
		status, last, err = perfAdminRequest(ctx, http.MethodGet, adminURL+"/api/tenants/tenant-one/health", adminToken, nil)
		if err == nil && status == http.StatusOK {
			var response struct {
				Data struct {
					Healthy bool `json:"healthy"`
				} `json:"data"`
			}
			if json.Unmarshal(last, &response) == nil && response.Data.Healthy {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("native perf tenant health did not become healthy: last=%s", last)
}

func perfAdminRequest(ctx context.Context, method, endpoint, token string, body any) (int, []byte, error) {
	var reader *bytes.Reader
	if body == nil {
		reader = bytes.NewReader(nil)
	} else {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return 0, nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	raw, readErr := io.ReadAll(response.Body)
	return response.StatusCode, raw, readErr
}

func benchmarkURLs() []string {
	raw := env("REALTIME_WS_URLS", env("REALTIME_WS_URL", "ws://tenant-one.localhost:14000/socket/websocket"))
	parts := strings.Split(raw, ",")
	urls := make([]string, 0, len(parts))
	for _, part := range parts {
		if value := strings.TrimSpace(part); value != "" {
			urls = append(urls, value)
		}
	}
	if len(urls) == 0 {
		return []string{"ws://tenant-one.localhost:14000/socket/websocket"}
	}
	return urls
}

func write(conn *websocket.Conn, value any) error {
	raw, _ := json.Marshal(value)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, raw)
}

func awaitReply(ctx context.Context, conn *websocket.Conn) error {
	for {
		_, raw, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var frame []json.RawMessage
		if json.Unmarshal(raw, &frame) != nil || len(frame) != 5 {
			continue
		}
		var event string
		_ = json.Unmarshal(frame[3], &event)
		if event != "phx_reply" {
			continue
		}
		var payload map[string]any
		_ = json.Unmarshal(frame[4], &payload)
		if payload["status"] != "ok" {
			return fmt.Errorf("join rejected: %s", raw)
		}
		return nil
	}
}

func percentile(values []int64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	index := int(float64(len(values)-1) * p)
	return float64(values[index]) / float64(time.Millisecond)
}

func closeAll(connections []*websocket.Conn) {
	for _, conn := range connections {
		_ = conn.Close(websocket.StatusNormalClosure, "benchmark complete")
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
