package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/supabase-community/go-realtime/internal/cluster"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "CLUSTER E2E FAILED:", err)
		os.Exit(1)
	}
	fmt.Println("CLUSTER E2E PASS: encrypted master-region control write RPC, control read replica, region-scoped metrics/status, startup Presence recovery, cross-node WebSocket/long-poll routing, Broadcast/Presence, mapped CDC placement/failover/rebalance/idle-slot maintenance, global quotas, owned-state reconciliation, notification-gap replay, and crashed-node cleanup")
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	token, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"role": "service_role", "sub": "cluster", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()}).SignedString([]byte("dev-secret"))
	metricsToken, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"role": "service_role", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()}).SignedString([]byte("super-secret-jwt-token-with-at-least-32-characters-long"))
	if err := setupClusterFixtures(ctx, metricsToken); err != nil {
		return fmt.Errorf("cluster fixture setup: %w", err)
	}
	rpcTenantID := fmt.Sprintf("cluster-rpc-%d", time.Now().UnixNano())
	if err := testMasterRegionUnavailable(ctx, metricsToken, rpcTenantID); err != nil {
		return err
	}
	var err error
	containerA := env("CLUSTER_CONTAINER_A", "go-realtime-cluster-a")
	if output, startErr := exec.CommandContext(ctx, "docker", "start", containerA).CombinedOutput(); startErr != nil {
		return fmt.Errorf("start node A: %w: %s", startErr, output)
	}
	if err = awaitHealth(ctx, env("CLUSTER_HTTP_A", "http://localhost:14300/healthcheck")); err != nil {
		return err
	}
	if err = testMasterRegionControlRPC(ctx, metricsToken, rpcTenantID); err != nil {
		return err
	}
	if err = testClusterMetrics(ctx, metricsToken); err != nil {
		return err
	}
	if err = testCrossNodeLongPoll(ctx, token); err != nil {
		return err
	}
	if err = testGlobalLimits(ctx); err != nil {
		return err
	}
	b, err := connect(ctx, env("CLUSTER_WS_B", "ws://tenant-one.localhost:14301/socket/websocket"), token, "b")
	if err != nil {
		return err
	}
	defer b.CloseNow()
	topic := "realtime:cluster-e2e"
	if err = join(ctx, b, topic, "b"); err != nil {
		return fmt.Errorf("node B join: %w", err)
	}
	if err = track(b, topic, "b", "node-b"); err != nil {
		return err
	}
	if _, err = awaitPresence(ctx, b, true, "b"); err != nil {
		return fmt.Errorf("local node B presence track: %w", err)
	}
	a, err := connect(ctx, env("CLUSTER_WS_A", "ws://tenant-one.localhost:14300/socket/websocket"), token, "a")
	if err != nil {
		return err
	}
	defer a.CloseNow()
	if err = join(ctx, a, topic, "a"); err != nil {
		return fmt.Errorf("node A join: %w", err)
	}
	state, err := await(ctx, a, "presence_state")
	if err != nil {
		return fmt.Errorf("node A startup presence state: %w", err)
	}
	if _, ok := state["b"]; !ok {
		return fmt.Errorf("node A did not recover node B presence: %#v", state)
	}
	if err = joinCDC(ctx, a, "realtime:cluster-cdc-a", "cdc-a"); err != nil {
		return fmt.Errorf("node A CDC join: %w", err)
	}
	if err = joinCDC(ctx, b, "realtime:cluster-cdc-b", "cdc-b"); err != nil {
		return fmt.Errorf("node B CDC join: %w", err)
	}
	database, err := pgx.Connect(ctx, env("TENANT_DATABASE_URL", "postgres://postgres:postgres@localhost:25432/postgres?sslmode=disable"))
	if err != nil {
		return err
	}
	defer database.Close(context.Background())
	if err = awaitCDCOwnerRegion(ctx, database, "region-a"); err != nil {
		return fmt.Errorf("initial mapped CDC owner: %w", err)
	}
	firstCDCID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_items(id,value) VALUES($1,'cluster-before-failover')`, firstCDCID); err != nil {
		return err
	}
	if _, err = awaitCDCValue(ctx, a, "cluster-before-failover"); err != nil {
		return fmt.Errorf("CDC leader local delivery: %w", err)
	}
	if _, err = awaitCDCValue(ctx, b, "cluster-before-failover"); err != nil {
		return fmt.Errorf("CDC cross-node relay: %w", err)
	}
	if err = testClusterTenantHealth(ctx, metricsToken, true); err != nil {
		return err
	}

	payload := map[string]any{"type": "broadcast", "event": "cross-node", "payload": map[string]any{"from": "a"}}
	if err = write(a, []any{"a", "send", topic, "broadcast", payload}); err != nil {
		return err
	}
	got, err := await(ctx, b, "broadcast")
	if err != nil {
		return err
	}
	if got["event"] != "cross-node" {
		return fmt.Errorf("unexpected cross-node payload: %#v", got)
	}
	if err = track(a, topic, "a", "node-a"); err != nil {
		return err
	}
	if _, err = awaitPresence(ctx, b, true, "a"); err != nil {
		return fmt.Errorf("cross-node presence track: %w", err)
	}
	untrack := map[string]any{"type": "presence", "event": "UNTRACK", "payload": map[string]any{}}
	if err = write(a, []any{"a", "untrack", topic, "presence", untrack}); err != nil {
		return err
	}
	if _, err = awaitPresence(ctx, b, false, "a"); err != nil {
		return fmt.Errorf("cross-node presence untrack: %w", err)
	}

	if err = track(a, topic, "crash-a", "node-a-before-crash"); err != nil {
		return err
	}
	if _, err = awaitPresence(ctx, b, true, "a"); err != nil {
		return fmt.Errorf("presence before crash: %w", err)
	}
	if output, killErr := exec.CommandContext(ctx, "docker", "kill", containerA).CombinedOutput(); killErr != nil {
		return fmt.Errorf("kill node A: %w: %s", killErr, output)
	}
	if _, err = awaitPresence(ctx, b, false, "a"); err != nil {
		return fmt.Errorf("crashed-node presence cleanup: %w", err)
	}
	secondCDCID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_items(id,value) VALUES($1,'cluster-after-failover')`, secondCDCID); err != nil {
		return err
	}
	change, err := awaitCDCValue(ctx, b, "cluster-after-failover")
	if err != nil {
		return fmt.Errorf("CDC delivery after leader crash: %w", err)
	}
	data, _ := change["data"].(map[string]any)
	record, _ := data["record"].(map[string]any)
	if record["value"] != "cluster-after-failover" {
		return fmt.Errorf("unexpected post-failover CDC payload: %#v", change)
	}
	if err = awaitCDCOwnerRegion(ctx, database, "region-b"); err != nil {
		return fmt.Errorf("fallback CDC owner: %w", err)
	}
	if err = testClusterTenantHealth(ctx, metricsToken, false); err != nil {
		return err
	}
	if output, startErr := exec.CommandContext(ctx, "docker", "start", containerA).CombinedOutput(); startErr != nil {
		return fmt.Errorf("restart node A: %w: %s", startErr, output)
	}
	if err = awaitHealth(ctx, env("CLUSTER_HTTP_A", "http://localhost:14300/healthcheck")); err != nil {
		return err
	}
	recovered, err := connect(ctx, env("CLUSTER_WS_A", "ws://tenant-one.localhost:14300/socket/websocket"), token, "recovered-a")
	if err != nil {
		return fmt.Errorf("recovered node A connect: %w", err)
	}
	if err = join(ctx, recovered, topic, "recovered-a"); err != nil {
		recovered.CloseNow()
		return fmt.Errorf("recovered node A join: %w", err)
	}
	state, err = await(ctx, recovered, "presence_state")
	if err != nil {
		recovered.CloseNow()
		return fmt.Errorf("recovered node A presence state: %w", err)
	}
	if _, ok := state["b"]; !ok {
		recovered.CloseNow()
		return fmt.Errorf("recovered node A did not load node B presence: %#v", state)
	}
	if err = awaitCDCOwnerRegion(ctx, database, "region-a"); err != nil {
		recovered.CloseNow()
		return fmt.Errorf("rebalanced CDC owner: %w", err)
	}
	rebalancedCDCID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_items(id,value) VALUES($1,'cluster-after-rebalance')`, rebalancedCDCID); err != nil {
		recovered.CloseNow()
		return err
	}
	if _, err = awaitCDCValue(ctx, b, "cluster-after-rebalance"); err != nil {
		recovered.CloseNow()
		return fmt.Errorf("CDC delivery after region rebalance: %w", err)
	}
	recovered.CloseNow()
	b.CloseNow()
	if err = awaitCDCIdle(ctx, database); err != nil {
		return err
	}
	return nil
}

func setupClusterFixtures(ctx context.Context, adminToken string) error {
	databaseURL := env("TENANT_DATABASE_URL", "postgres://postgres:postgres@localhost:25432/postgres?sslmode=disable")
	database, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer database.Close(context.Background())
	if _, err = database.Exec(ctx, `CREATE TABLE IF NOT EXISTS public.e2e_items(id bigint PRIMARY KEY, value text);
		ALTER TABLE public.e2e_items REPLICA IDENTITY FULL;
		GRANT SELECT ON TABLE public.e2e_items TO anon, authenticated, service_role;
		TRUNCATE public.e2e_items`); err != nil {
		return err
	}
	var publicationExists bool
	if err = database.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname='supabase_realtime')`).Scan(&publicationExists); err != nil {
		return err
	}
	if !publicationExists {
		if _, err = database.Exec(ctx, `CREATE PUBLICATION supabase_realtime`); err != nil {
			return err
		}
	}
	var tablePublished bool
	if err = database.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname='supabase_realtime' AND schemaname='public' AND tablename='e2e_items')`).Scan(&tablePublished); err != nil {
		return err
	}
	if !tablePublished {
		if _, err = database.Exec(ctx, `ALTER PUBLICATION supabase_realtime ADD TABLE public.e2e_items`); err != nil {
			return err
		}
	}
	body, err := json.Marshal(map[string]any{"tenant": map[string]any{
		"external_id": "tenant-one", "jwt_secret": "dev-secret",
		"max_events_per_second": 100000, "max_joins_per_second": 100000,
		"max_payload_size_in_kb": 3000, "max_concurrent_users": 1000,
		"extensions": []any{map[string]any{
			"type": "postgres_cdc_rls",
			"settings": map[string]any{
				"region": "local", "db_host": "postgres", "db_port": "5432", "db_name": "postgres",
				"db_user": "supabase_admin", "db_password": "postgres", "db_user_realtime": "supabase_realtime_admin",
				"db_pass_realtime": "postgres", "ssl_enforced": false, "publication": "supabase_realtime",
				"slot_name": "supabase_realtime_replication_slot", "poll_max_changes": 25, "db_queue_target": 100,
			},
		}},
	}})
	if err != nil {
		return err
	}
	base := env("CLUSTER_ADMIN_BASE", "http://localhost:14000")
	status, response, err := adminRequest(ctx, http.MethodPost, base+"/api/tenants", adminToken, body)
	if err != nil || status != http.StatusOK && status != http.StatusCreated {
		return fmt.Errorf("tenant upsert status=%d body=%q err=%v", status, response, err)
	}
	return nil
}

func awaitCDCOwnerRegion(ctx context.Context, database *pgx.Conn, expected string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var regions string
		err := database.QueryRow(ctx, `SELECT COALESCE(string_agg(DISTINCT n.region,',' ORDER BY n.region),'')
			FROM _realtime.go_cluster_cdc_status c
			JOIN _realtime.go_cluster_nodes n ON n.node_id=c.source
			WHERE c.tenant_id='tenant-one' AND c.connected AND n.last_seen_at >= now()-interval '2 seconds'`).Scan(&regions)
		if err == nil && regions == expected {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wanted region %q, last regions=%q query_error=%v: %w", expected, regions, err, ctx.Err())
		case <-ticker.C:
		}
	}
}

func testMasterRegionUnavailable(ctx context.Context, token, tenantID string) error {
	body, _ := json.Marshal(map[string]any{"tenant": map[string]any{"external_id": tenantID, "jwt_secret": "cluster-rpc-secret"}})
	status, response, err := adminRequest(ctx, http.MethodPost, env("CLUSTER_HTTP_B", "http://localhost:14301")+"/api/tenants", token, body)
	if err != nil {
		return fmt.Errorf("non-master control write without master: %w", err)
	}
	if status != http.StatusUnprocessableEntity || !bytes.Contains(response, []byte("master region")) {
		return fmt.Errorf("non-master write did not fail closed without master: status=%d body=%q", status, response)
	}
	return nil
}

func testMasterRegionControlRPC(ctx context.Context, token, tenantID string) error {
	base := env("CLUSTER_HTTP_B", "http://localhost:14301")
	secret := "cluster-rpc-secret"
	createBody, _ := json.Marshal(map[string]any{"tenant": map[string]any{"external_id": tenantID, "jwt_secret": secret, "max_events_per_second": 321}})
	status, response, err := adminRequest(ctx, http.MethodPost, base+"/api/tenants", token, createBody)
	if err != nil || status != http.StatusCreated || !bytes.Contains(response, []byte(tenantID)) {
		return fmt.Errorf("master-region create RPC: status=%d body=%q err=%v", status, response, err)
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _, _ = adminRequest(cleanupCtx, http.MethodDelete, base+"/api/tenants/"+tenantID, token, nil)
	}()
	updateBody, _ := json.Marshal(map[string]any{"tenant": map[string]any{"name": "master-rpc-updated", "max_events_per_second": 654}})
	status, response, err = adminRequest(ctx, http.MethodPut, base+"/api/tenants/"+tenantID, token, updateBody)
	if err != nil || status != http.StatusOK || !bytes.Contains(response, []byte("master-rpc-updated")) {
		return fmt.Errorf("master-region update RPC: status=%d body=%q err=%v", status, response, err)
	}
	database, err := pgx.Connect(ctx, env("CLUSTER_DATABASE_URL", "postgres://supabase_admin:postgres@localhost:25432/postgres?sslmode=disable"))
	if err != nil {
		return err
	}
	defer database.Close(context.Background())
	var name string
	var eventLimit int
	if err = database.QueryRow(ctx, `SELECT name,max_events_per_second FROM _realtime.tenants WHERE external_id=$1`, tenantID).Scan(&name, &eventLimit); err != nil || name != "master-rpc-updated" || eventLimit != 654 {
		return fmt.Errorf("master-region persisted update: name=%q limit=%d err=%v", name, eventLimit, err)
	}
	var replicaConnections int
	if err = database.QueryRow(ctx, `SELECT count(*)::int FROM pg_stat_activity WHERE application_name='supabase_mt_realtime_ro'`).Scan(&replicaConnections); err != nil || replicaConnections < 1 {
		return fmt.Errorf("control read-replica connection: count=%d err=%v", replicaConnections, err)
	}
	var plaintextEvents int
	if err = database.QueryRow(ctx, `SELECT count(*)::int FROM _realtime.go_cluster_events
		WHERE kind IN ('control_request','control_response')
		AND (position(convert_to($1,'UTF8') in COALESCE(binary_payload,''::bytea)) > 0 OR payload::text LIKE '%' || $1 || '%')`, secret).Scan(&plaintextEvents); err != nil || plaintextEvents != 0 {
		return fmt.Errorf("control RPC payload encryption: plaintext_events=%d err=%v", plaintextEvents, err)
	}
	if err = testMasterRegionFeatureFlagRPC(ctx, base, database, tenantID); err != nil {
		return err
	}
	status, response, err = adminRequest(ctx, http.MethodDelete, base+"/api/tenants/"+tenantID, token, nil)
	if err != nil || status != http.StatusNoContent {
		return fmt.Errorf("master-region delete RPC: status=%d body=%q err=%v", status, response, err)
	}
	var remaining int
	if err = database.QueryRow(ctx, `SELECT count(*)::int FROM _realtime.tenants WHERE external_id=$1`, tenantID).Scan(&remaining); err != nil || remaining != 0 {
		return fmt.Errorf("master-region persisted delete: remaining=%d err=%v", remaining, err)
	}
	return nil
}

func testMasterRegionFeatureFlagRPC(ctx context.Context, base string, database *pgx.Conn, suffix string) error {
	name := "cluster-rpc-" + suffix
	csrf := dashboardCSRF("super-secret-jwt-token-with-at-least-32-characters-long")
	status, err := dashboardFormRequest(ctx, base+"/admin/feature-flags", url.Values{"action": {"create"}, "name": {name}, "csrf": {csrf}})
	if err != nil || status != http.StatusSeeOther {
		return fmt.Errorf("master-region feature-flag create RPC: status=%d err=%v", status, err)
	}
	var id string
	var enabled bool
	if err = database.QueryRow(ctx, `SELECT id::text,enabled FROM _realtime.feature_flags WHERE name=$1`, name).Scan(&id, &enabled); err != nil || enabled {
		return fmt.Errorf("master-region feature-flag create persisted: id=%q enabled=%v err=%v", id, enabled, err)
	}
	defer database.Exec(context.Background(), `DELETE FROM _realtime.feature_flags WHERE name=$1`, name)
	status, err = dashboardFormRequest(ctx, base+"/admin/feature-flags", url.Values{"action": {"toggle"}, "name": {name}, "enabled": {"true"}, "csrf": {csrf}})
	if err != nil || status != http.StatusSeeOther {
		return fmt.Errorf("master-region feature-flag update RPC: status=%d err=%v", status, err)
	}
	if err = database.QueryRow(ctx, `SELECT enabled FROM _realtime.feature_flags WHERE id=$1`, id).Scan(&enabled); err != nil || !enabled {
		return fmt.Errorf("master-region feature-flag update persisted: enabled=%v err=%v", enabled, err)
	}
	status, err = dashboardFormRequest(ctx, base+"/admin/feature-flags", url.Values{"action": {"delete"}, "id": {id}, "csrf": {csrf}})
	if err != nil || status != http.StatusSeeOther {
		return fmt.Errorf("master-region feature-flag delete RPC: status=%d err=%v", status, err)
	}
	var remaining int
	if err = database.QueryRow(ctx, `SELECT count(*)::int FROM _realtime.feature_flags WHERE id=$1`, id).Scan(&remaining); err != nil || remaining != 0 {
		return fmt.Errorf("master-region feature-flag delete persisted: remaining=%d err=%v", remaining, err)
	}
	return nil
}

func dashboardCSRF(secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte("go-realtime-dashboard-csrf-v1"))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func dashboardFormRequest(ctx context.Context, endpoint string, values url.Values) (int, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(values.Encode()))
	if err != nil {
		return 0, err
	}
	request.SetBasicAuth("test_user", "test_password")
	request.Header.Set("content-type", "application/x-www-form-urlencoded")
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(request)
	if err != nil {
		return 0, err
	}
	response.Body.Close()
	return response.StatusCode, nil
}

func adminRequest(ctx context.Context, method, url, token string, body []byte) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("authorization", "Bearer "+token)
	if body != nil {
		request.Header.Set("content-type", "application/json")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	return response.StatusCode, responseBody, err
}

func testClusterTenantHealth(ctx context.Context, token string, bothNodes bool) error {
	urls := []string{env("CLUSTER_HTTP_B", "http://localhost:14301")}
	if bothNodes {
		urls = append([]string{env("CLUSTER_HTTP_A", "http://localhost:14300")}, urls...)
	}
	var connected int
	for index, base := range urls {
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/tenants/tenant-one/health", nil)
		request.Header.Set("authorization", "Bearer "+token)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return fmt.Errorf("cluster tenant health %s: %w", base, err)
		}
		body, readErr := io.ReadAll(response.Body)
		response.Body.Close()
		var payload struct {
			Data map[string]any `json:"data"`
		}
		if readErr != nil || response.StatusCode != http.StatusOK || json.Unmarshal(body, &payload) != nil {
			return fmt.Errorf("cluster tenant health %s status=%d body=%q err=%v", base, response.StatusCode, body, readErr)
		}
		value, ok := payload.Data["connected_cluster"].(float64)
		if !ok {
			return fmt.Errorf("cluster tenant health %s has invalid connection count: %#v", base, payload.Data)
		}
		current := int(value)
		if payload.Data["healthy"] != true || payload.Data["db_connected"] != true || payload.Data["replication_connected"] != true || current < 1 || payload.Data["node"] == "" {
			return fmt.Errorf("cluster tenant health %s mismatch: %#v", base, payload.Data)
		}
		if index > 0 && current != connected {
			return fmt.Errorf("cluster tenant connection count differs: first=%d current=%d", connected, current)
		}
		connected = current
	}
	return nil
}

func awaitCDCValue(ctx context.Context, connection *websocket.Conn, value string) (map[string]any, error) {
	for {
		change, err := await(ctx, connection, "postgres_changes")
		if err != nil {
			return nil, err
		}
		data, _ := change["data"].(map[string]any)
		record, _ := data["record"].(map[string]any)
		if record["value"] == value {
			return change, nil
		}
	}
}

func testClusterMetrics(ctx context.Context, token string) error {
	base := env("CLUSTER_HTTP_A", "http://localhost:14300")
	all, err := metricsRequest(ctx, base+"/metrics", token)
	if err != nil {
		return fmt.Errorf("all-node metrics: %w", err)
	}
	if !strings.Contains(all, `realtime_connected_clients{region="region-a"}`) || !strings.Contains(all, `realtime_connected_clients{region="region-b"}`) {
		return fmt.Errorf("all-node metrics missing regions: %q", all)
	}
	regional, err := metricsRequest(ctx, base+"/metrics/region-b", token)
	if err != nil {
		return fmt.Errorf("regional metrics: %w", err)
	}
	if !strings.Contains(regional, `region="region-b"`) || strings.Contains(regional, `region="region-a"`) {
		return fmt.Errorf("regional metrics were not isolated: %q", regional)
	}
	empty, err := metricsRequest(ctx, base+"/metrics/missing-region", token)
	if err != nil {
		return fmt.Errorf("empty regional metrics: %w", err)
	}
	if empty != "" {
		return fmt.Errorf("missing-region metrics should be empty: %q", empty)
	}

	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/status", nil)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return fmt.Errorf("cluster status: %w", err)
	}
	status, readErr := io.ReadAll(response.Body)
	response.Body.Close()
	if readErr != nil || response.StatusCode != http.StatusOK || !bytes.Contains(status, []byte("region-a")) || !bytes.Contains(status, []byte("region-b")) {
		return fmt.Errorf("cluster status missing node regions: status=%d body=%q err=%v", response.StatusCode, status, readErr)
	}
	return nil
}

func metricsRequest(ctx context.Context, url, token string) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	request.Header.Set("authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return "", err
	}
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("status=%d body=%q", response.StatusCode, body)
	}
	return string(body), nil
}

func awaitCDCIdle(ctx context.Context, database *pgx.Conn) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var subscriptions int
		if err := database.QueryRow(ctx, `SELECT count(*)::int FROM _realtime.go_cluster_cdc_subscriptions WHERE tenant_id='tenant-one'`).Scan(&subscriptions); err != nil {
			return fmt.Errorf("cluster CDC subscription count: %w", err)
		}
		var active bool
		var lagBytes int64
		err := database.QueryRow(ctx, `SELECT active,COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn),0)::bigint
			FROM pg_replication_slots WHERE slot_name='supabase_realtime_replication_slot_go'`).Scan(&active, &lagBytes)
		if err != nil {
			return fmt.Errorf("Go CDC slot state: %w", err)
		}
		if subscriptions == 0 && !active && lagBytes < 1_000_000 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("CDC did not become idle: subscriptions=%d active=%v lag_bytes=%d: %w", subscriptions, active, lagBytes, ctx.Err())
		case <-ticker.C:
		}
	}
}

func testGlobalLimits(ctx context.Context) error {
	databaseURL := env("CLUSTER_DATABASE_URL", "postgres://supabase_admin:postgres@localhost:25432/postgres?sslmode=disable")
	replayed := make(chan cluster.Event, 1)
	one, err := cluster.New(ctx, databaseURL, "_realtime", "quota-one", "", "", 250*time.Millisecond, 1500*time.Millisecond, func(event cluster.Event) error {
		if event.Kind == "periodic_replay_probe" {
			select {
			case replayed <- event:
			default:
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("quota bus one: %w", err)
	}
	defer one.Close()
	two, err := cluster.New(ctx, databaseURL, "_realtime", "quota-two", "", "", 250*time.Millisecond, 1500*time.Millisecond, nil)
	if err != nil {
		return fmt.Errorf("quota bus two: %w", err)
	}
	defer two.Close()
	database, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("cluster reconciliation database: %w", err)
	}
	defer database.Close(context.Background())
	tenantID := fmt.Sprintf("quota-%d", time.Now().UnixNano())
	allowed, err := one.ReserveConnection(ctx, tenantID, "quota-client-one", 1)
	if err != nil || !allowed {
		return fmt.Errorf("first global connection reservation allowed=%v err=%v", allowed, err)
	}
	allowed, err = two.ReserveConnection(ctx, tenantID, "quota-client-two", 1)
	if err != nil || allowed {
		return fmt.Errorf("second global connection reservation allowed=%v err=%v", allowed, err)
	}
	if err = one.ReleaseConnection(ctx, "quota-client-one"); err != nil {
		return err
	}
	allowed, err = two.ReserveConnection(ctx, tenantID, "quota-client-two", 1)
	if err != nil || !allowed {
		return fmt.Errorf("released global connection capacity allowed=%v err=%v", allowed, err)
	}
	allowed, err = one.AllowRate(ctx, tenantID, "events", 1, 1, time.Second)
	if err != nil || !allowed {
		return fmt.Errorf("first global rate event allowed=%v err=%v", allowed, err)
	}
	allowed, err = two.AllowRate(ctx, tenantID, "events", 1, 1, time.Second)
	if err != nil || allowed {
		return fmt.Errorf("second global rate event allowed=%v err=%v", allowed, err)
	}

	stateTenant := fmt.Sprintf("state-%d", time.Now().UnixNano())
	stateClient := "state-client-" + uuid.NewString()
	stateSubscription := "state-subscription-" + uuid.NewString()
	if allowed, err = one.ReserveConnection(ctx, stateTenant, stateClient, 10); err != nil || !allowed {
		return fmt.Errorf("state reservation allowed=%v err=%v", allowed, err)
	}
	if _, err = one.RegisterCDCSubscription(ctx, stateTenant, stateSubscription); err != nil {
		return fmt.Errorf("state CDC subscription: %w", err)
	}
	if err = one.SetCDCStatus(ctx, stateTenant, true); err != nil {
		return fmt.Errorf("state CDC status: %w", err)
	}
	for _, statement := range []struct {
		query string
		value string
	}{
		{`DELETE FROM _realtime.go_cluster_connections WHERE client_id=$1`, stateClient},
		{`DELETE FROM _realtime.go_cluster_cdc_subscriptions WHERE subscription_id=$1`, stateSubscription},
		{`DELETE FROM _realtime.go_cluster_cdc_status WHERE tenant_id=$1`, stateTenant},
	} {
		if _, err = database.Exec(ctx, statement.query, statement.value); err != nil {
			return fmt.Errorf("simulate stale-node state cleanup: %w", err)
		}
	}
	if err = awaitClusterOwnedState(ctx, database, stateClient, stateSubscription, stateTenant, true); err != nil {
		return err
	}
	if err = one.ReleaseConnection(ctx, stateClient); err != nil {
		return err
	}
	if _, err = one.UnregisterCDCSubscription(ctx, stateTenant, stateSubscription); err != nil {
		return err
	}
	if err = one.SetCDCStatus(ctx, stateTenant, false); err != nil {
		return err
	}
	if err = awaitClusterOwnedState(ctx, database, stateClient, stateSubscription, stateTenant, false); err != nil {
		return err
	}

	probeID := uuid.NewString()
	if _, err = database.Exec(ctx, `INSERT INTO _realtime.go_cluster_events(id,source,kind,tenant_id)
		VALUES($1,'notification-gap-probe','periodic_replay_probe',$2)`, probeID, stateTenant); err != nil {
		return fmt.Errorf("insert notification-gap replay probe: %w", err)
	}
	defer database.Exec(context.Background(), `DELETE FROM _realtime.go_cluster_events WHERE id=$1`, probeID)
	select {
	case event := <-replayed:
		if event.ID != probeID {
			return fmt.Errorf("unexpected periodic replay event %q", event.ID)
		}
	case <-time.After(3 * time.Second):
		return fmt.Errorf("durable cluster event was not replayed without a LISTEN notification")
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func awaitClusterOwnedState(ctx context.Context, database *pgx.Conn, clientID, subscriptionID, tenantID string, present bool) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var connections, subscriptions, statuses int
		err := database.QueryRow(ctx, `SELECT
			(SELECT count(*)::int FROM _realtime.go_cluster_connections WHERE client_id=$1),
			(SELECT count(*)::int FROM _realtime.go_cluster_cdc_subscriptions WHERE subscription_id=$2),
			(SELECT count(*)::int FROM _realtime.go_cluster_cdc_status WHERE tenant_id=$3 AND connected)`,
			clientID, subscriptionID, tenantID).Scan(&connections, &subscriptions, &statuses)
		want := 0
		if present {
			want = 1
		}
		if err == nil && connections == want && subscriptions == want && statuses == want {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster owned state present=%v connections=%d subscriptions=%d statuses=%d query_error=%v: %w", present, connections, subscriptions, statuses, err, ctx.Err())
		case <-ticker.C:
		}
	}
}

type longPollResponse struct {
	Status   int      `json:"status"`
	Token    string   `json:"token"`
	Messages []string `json:"messages"`
}

func testCrossNodeLongPoll(ctx context.Context, apiKey string) error {
	bBase := env("CLUSTER_HTTP_TENANT_B", "http://tenant-one.localhost:14301/socket/longpoll")
	aBase := env("CLUSTER_HTTP_TENANT_A", "http://tenant-one.localhost:14300/socket/longpoll")
	initial, err := longPollRequest(ctx, http.MethodGet, bBase+"?vsn=2.0.0&apikey="+apiKey, nil)
	if err != nil || initial.Status != http.StatusGone || initial.Token == "" {
		return fmt.Errorf("node B long-poll open: response=%#v err=%v", initial, err)
	}
	endpoint := aBase + "?vsn=2.0.0&apikey=" + apiKey + "&token=" + initial.Token
	topic := "realtime:cluster-longpoll"
	join, _ := json.Marshal([]any{"lp", "lp", topic, "phx_join", map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": true, "ack": true}, "presence": map[string]any{"enabled": true, "key": "lp"}, "postgres_changes": []any{}}}})
	posted, err := longPollRequest(ctx, http.MethodPost, endpoint, join)
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("cross-node long-poll POST: response=%#v err=%v", posted, err)
	}
	polled, err := longPollRequest(ctx, http.MethodGet, endpoint, nil)
	if err != nil || polled.Status != http.StatusOK || !hasLongPollEvent(polled.Messages, "phx_reply") || !hasLongPollEvent(polled.Messages, "presence_state") {
		return fmt.Errorf("cross-node long-poll GET: response=%#v err=%v", polled, err)
	}
	leave, _ := json.Marshal([]any{"lp", "lp-l", topic, "phx_leave", map[string]any{}})
	_, _ = longPollRequest(ctx, http.MethodPost, endpoint, leave)
	return nil
}

func longPollRequest(ctx context.Context, method, url string, body []byte) (longPollResponse, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return longPollResponse{}, err
	}
	if body != nil {
		req.Header.Set("content-type", "application/x-ndjson")
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return longPollResponse{}, err
	}
	defer response.Body.Close()
	var result longPollResponse
	err = json.NewDecoder(response.Body).Decode(&result)
	return result, err
}

func hasLongPollEvent(messages []string, event string) bool {
	for _, message := range messages {
		var fields []json.RawMessage
		if json.Unmarshal([]byte(message), &fields) != nil || len(fields) != 5 {
			continue
		}
		var got string
		_ = json.Unmarshal(fields[3], &got)
		if got == event {
			return true
		}
	}
	return false
}

func track(c *websocket.Conn, topic, ref, name string) error {
	presence := map[string]any{"type": "presence", "event": "TRACK", "payload": map[string]any{"name": name}}
	return write(c, []any{ref, ref, topic, "presence", presence})
}

func awaitHealth(ctx context.Context, url string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		response, err := http.DefaultClient.Do(req)
		if err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("node A health: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func awaitPresence(ctx context.Context, c *websocket.Conn, join bool, key string) (map[string]any, error) {
	for {
		payload, err := await(ctx, c, "presence_diff")
		if err != nil {
			return nil, err
		}
		field := "leaves"
		if join {
			field = "joins"
		}
		entries, _ := payload[field].(map[string]any)
		if _, ok := entries[key]; ok {
			return payload, nil
		}
	}
}

func connect(ctx context.Context, base, token, label string) (*websocket.Conn, error) {
	c, _, err := websocket.Dial(ctx, base+"?vsn=2.0.0&apikey="+token, nil)
	if err != nil {
		return nil, fmt.Errorf("node %s dial: %w", label, err)
	}
	return c, nil
}

func join(ctx context.Context, c *websocket.Conn, topic, ref string) error {
	payload := map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": true}, "presence": map[string]any{"enabled": true, "key": ref}, "postgres_changes": []any{}}}
	if err := write(c, []any{ref, ref, topic, "phx_join", payload}); err != nil {
		return err
	}
	_, err := await(ctx, c, "phx_reply")
	return err
}

func joinCDC(ctx context.Context, c *websocket.Conn, topic, ref string) error {
	payload := map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{map[string]any{"event": "INSERT", "schema": "public", "table": "e2e_items"}}}}
	if err := write(c, []any{ref, ref, topic, "phx_join", payload}); err != nil {
		return err
	}
	if _, err := await(ctx, c, "phx_reply"); err != nil {
		return err
	}
	system, err := await(ctx, c, "system")
	if err != nil {
		return err
	}
	if system["extension"] != "postgres_changes" || system["status"] != "ok" {
		return fmt.Errorf("CDC subscription rejected: %#v", system)
	}
	return nil
}

func write(c *websocket.Conn, value any) error {
	raw, _ := json.Marshal(value)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.Write(ctx, websocket.MessageText, raw)
}

func await(ctx context.Context, c *websocket.Conn, event string) (map[string]any, error) {
	for {
		_, raw, err := c.Read(ctx)
		if err != nil {
			return nil, err
		}
		var fields []json.RawMessage
		if json.Unmarshal(raw, &fields) != nil || len(fields) != 5 {
			continue
		}
		var gotEvent string
		_ = json.Unmarshal(fields[3], &gotEvent)
		if gotEvent != event {
			continue
		}
		var payload map[string]any
		_ = json.Unmarshal(fields[4], &payload)
		return payload, nil
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
