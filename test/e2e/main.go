package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type frame struct {
	JoinRef any
	Ref     any
	Topic   string
	Event   string
	Payload map[string]any
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "E2E FAILED:", err)
		os.Exit(1)
	}
	fmt.Println("E2E PASS: request IDs, strict Admin/metrics auth, exact tenant health, control read-replica routing, operations/SQL diagnostics/OpenAPI/core metrics, JWT-JWKS, Phoenix V1/V2 WebSocket/long-poll including CORS/error survival/empty timeout/V1-V2 leave, token expiry and refresh revocation, protocol errors/channel lifecycle including malformed binary survival, binary Broadcast, authenticated/anon private-channel RLS, revoked grants, query-canceled/missing-partition/unavailable-database/connect-rate failures, tenant database capacity HTTP/WS errors, authorization queue exhaustion/error-window recovery, and denied-write replies, Presence, HTTP/database Broadcast payload/rate admission, replay, typed postgres_changes filters/select/multiple IDs/value types/unchanged TOAST/max-record 413/schema/publication evolution/replica identity, bounded transaction chunking, independent database-change rate admission, and CDC RLS")
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	base := env("REALTIME_URL", "http://localhost:14000")
	wsBase := env("REALTIME_WS_URL", "ws://tenant-one.localhost:14000/socket/websocket")
	httpURL := strings.Replace(base, "//realtime:", "//tenant-one.realtime:", 1)
	if strings.Contains(base, "localhost") {
		httpURL = strings.Replace(base, "localhost", "tenant-one.localhost", 1)
	}
	adminSecret := env("ADMIN_JWT_SECRET", "super-secret-jwt-token-with-at-least-32-characters-long")
	tenantSecret := env("TENANT_JWT_SECRET", "dev-secret")
	admin := sign(adminSecret, jwt.MapClaims{"role": "authenticated", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	user := sign(tenantSecret, jwt.MapClaims{"role": "service_role", "sub": "e2e", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	if err := waitHealth(ctx, base+"/healthcheck"); err != nil {
		return err
	}
	if err := testRequestIDs(ctx, base); err != nil {
		return err
	}
	body := map[string]any{"tenant": map[string]any{"external_id": "tenant-one", "jwt_secret": tenantSecret, "max_events_per_second": 100000, "max_joins_per_second": 100000, "max_payload_size_in_kb": 3000, "max_concurrent_users": 1000, "extensions": []any{map[string]any{"type": "postgres_cdc_rls", "settings": map[string]any{"region": "local", "db_host": env("TENANT_DB_HOST", "localhost"), "db_port": "5432", "db_name": "postgres", "db_user": "postgres", "db_password": "postgres", "db_user_realtime": "supabase_realtime_admin", "db_pass_realtime": "postgres", "ssl_enforced": false, "publication": "supabase_realtime", "slot_name": "supabase_realtime_replication_slot", "poll_max_changes": 25, "db_queue_target": 100}}}}}
	if status, raw, err := request(ctx, "POST", base+"/api/tenants", admin, body, nil); err != nil || status != 200 && status != 201 {
		return fmt.Errorf("tenant upsert status=%d err=%v body=%s", status, err, raw)
	}
	if status, raw, err := request(ctx, "GET", base+"/api/tenants/tenant-one", admin, nil, nil); err != nil || status != 200 || !bytes.Contains(raw, []byte(`"external_id":"tenant-one"`)) {
		return fmt.Errorf("tenant show status=%d err=%v body=%s", status, err, raw)
	}
	if status, raw, err := request(ctx, "POST", base+"/api/tenants/tenant-one/reload", admin, nil, nil); err != nil || status != http.StatusNoContent {
		return fmt.Errorf("tenant health reset status=%d err=%v body=%s", status, err, raw)
	}
	if err := waitTenantHealth(ctx, base, admin, 0, false, false, true); err != nil {
		return fmt.Errorf("idle tenant health: %w", err)
	}
	if status, _, err := requestHeaders(ctx, "GET", base+"/api/tenants", http.Header{"apikey": []string{admin}}); err != nil || status != http.StatusForbidden {
		return fmt.Errorf("Admin apikey must be rejected: status=%d err=%v", status, err)
	}
	if status, _, err := requestHeaders(ctx, "GET", base+"/api/tenants", http.Header{"Authorization": []string{"bearer " + admin}}); err != nil || status != http.StatusForbidden {
		return fmt.Errorf("Admin lowercase bearer must be rejected: status=%d err=%v", status, err)
	}
	cleanableAdmin := admin[:8] + "%20" + admin[8:]
	if status, raw, err := requestHeaders(ctx, "GET", base+"/api/tenants", http.Header{"Authorization": []string{"Bearer " + cleanableAdmin}}); err != nil || status != http.StatusOK {
		return fmt.Errorf("Admin URI-cleaned bearer: status=%d err=%v body=%s", status, err, raw)
	}
	if status, raw, err := request(ctx, "GET", base+"/metrics", admin, nil, nil); err != nil || status != 200 || len(raw) == 0 {
		return fmt.Errorf("metrics status=%d err=%v body=%s", status, err, raw)
	}
	if status, _, err := requestHeaders(ctx, "GET", base+"/metrics", http.Header{"apikey": []string{admin}}); err != nil || status != http.StatusForbidden {
		return fmt.Errorf("metrics apikey must be rejected: status=%d err=%v", status, err)
	}
	if status, raw, err := request(ctx, "GET", base+"/api/openapi", "", nil, nil); err != nil || status != 200 || !bytes.Contains(raw, []byte(`"version":"2.111.1"`)) || !bytes.Contains(raw, []byte(`"/api/tenants/{tenant_id}/health"`)) {
		return fmt.Errorf("OpenAPI status=%d err=%v body=%s", status, err, raw)
	}
	if err := testOperationalPages(ctx, base); err != nil {
		return err
	}
	if status, _, err := request(ctx, "GET", base+"/api/tenants", "invalid", nil, nil); err != nil || status != 403 {
		return fmt.Errorf("admin rejection status=%d err=%v", status, err)
	}
	const shapeTenant = "e2e-admin-shape"
	if status, _, err := request(ctx, http.MethodDelete, base+"/api/tenants/"+shapeTenant, admin, nil, nil); err != nil || status != http.StatusNoContent {
		return fmt.Errorf("Admin shape cleanup status=%d err=%v", status, err)
	}
	shapeBody := map[string]any{
		"tenant": map[string]any{
			"external_id": shapeTenant, "name": "client-supplied-name", "jwt_secret": tenantSecret,
			"extensions": []any{
				map[string]any{
					"type": "postgres_cdc_rls",
					"settings": map[string]any{
						"region": "local", "db_host": env("TENANT_DB_HOST", "localhost"), "db_port": "5432", "db_name": "postgres",
						"db_user": "postgres", "db_password": "postgres", "db_user_realtime": "supabase_realtime_admin", "db_pass_realtime": "postgres",
						"ssl_enforced": false, "publication": "supabase_realtime", "slot_name": "e2e_admin_shape_slot",
					},
				},
			},
		},
	}
	status, raw, err := request(ctx, http.MethodPost, base+"/api/tenants", admin, shapeBody, nil)
	if err != nil || status != http.StatusCreated {
		return fmt.Errorf("Admin shape create status=%d err=%v body=%s", status, err, raw)
	}
	var shapeResponse struct {
		Data map[string]any `json:"data"`
	}
	if json.Unmarshal(raw, &shapeResponse) != nil || shapeResponse.Data["name"] != shapeTenant || shapeResponse.Data["external_id"] != shapeTenant {
		return fmt.Errorf("Admin initial name contract mismatch: %s", raw)
	}
	if status, _, err = request(ctx, http.MethodDelete, base+"/api/tenants/"+shapeTenant, admin, nil, nil); err != nil || status != http.StatusNoContent {
		return fmt.Errorf("Admin shape delete status=%d err=%v", status, err)
	}
	tenantDSN := env("TENANT_DB_DSN", "postgres://postgres:postgres@localhost:25432/postgres?sslmode=disable")
	conn, err := pgx.Connect(ctx, tenantDSN)
	if err != nil {
		return fmt.Errorf("tenant db: %w", err)
	}
	defer conn.Close(context.Background())
	adminDSN := env("TENANT_DB_ADMIN_DSN", strings.Replace(tenantDSN, "//postgres:", "//supabase_admin:", 1))
	adminDB, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		return fmt.Errorf("tenant admin db: %w", err)
	}
	defer adminDB.Close(context.Background())
	if env("TEST_GO_CONTROL_REPLICA", "false") == "true" {
		var readReplicaConnections int
		if err = conn.QueryRow(ctx, `SELECT count(*)::int FROM pg_stat_activity WHERE datname=current_database() AND application_name='supabase_mt_realtime_ro'`).Scan(&readReplicaConnections); err != nil {
			return fmt.Errorf("inspect control replica connection: %w", err)
		}
		if readReplicaConnections < 1 {
			return fmt.Errorf("control replica pool was configured but no supabase_mt_realtime_ro connection is active")
		}
	}
	if _, err = conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS public.e2e_items(id bigint PRIMARY KEY, value text);
		ALTER TABLE public.e2e_items REPLICA IDENTITY FULL;
		GRANT SELECT ON TABLE public.e2e_items TO anon, authenticated, service_role;`); err != nil {
		return err
	}
	var published bool
	if err = conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname='supabase_realtime' AND schemaname='public' AND tablename='e2e_items')`).Scan(&published); err != nil {
		return err
	}
	if !published {
		if _, err = conn.Exec(ctx, `ALTER PUBLICATION supabase_realtime ADD TABLE public.e2e_items`); err != nil {
			return err
		}
	}
	if _, err = conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS public.e2e_rls_items(id bigint PRIMARY KEY, owner_id text NOT NULL, value text);
		ALTER TABLE public.e2e_rls_items REPLICA IDENTITY FULL;
		ALTER TABLE public.e2e_rls_items ENABLE ROW LEVEL SECURITY;
		GRANT SELECT ON TABLE public.e2e_rls_items TO authenticated, service_role;
		DROP POLICY IF EXISTS e2e_owner_select ON public.e2e_rls_items;
		CREATE POLICY e2e_owner_select ON public.e2e_rls_items FOR SELECT TO authenticated
		USING (owner_id = (current_setting('request.jwt.claims', true)::jsonb ->> 'sub'));`); err != nil {
		return err
	}
	if _, err = conn.Exec(ctx, `GRANT SELECT, INSERT ON realtime.messages TO anon, authenticated, service_role;
		DROP POLICY IF EXISTS e2e_private_read ON realtime.messages;
		DROP POLICY IF EXISTS e2e_private_write ON realtime.messages;
		DROP POLICY IF EXISTS e2e_private_anon_read ON realtime.messages;
		DROP POLICY IF EXISTS e2e_private_anon_write ON realtime.messages;
		CREATE POLICY e2e_private_read ON realtime.messages FOR SELECT TO authenticated
		USING (topic = current_setting('realtime.topic', true)
			AND (current_setting('request.jwt.claims', true)::jsonb ->> 'sub') = 'alice'
			AND (topic NOT LIKE 'headers-%' OR current_setting('request.headers', true)::jsonb ->> 'x-e2e-policy' = 'allowed')
			AND extension IN ('broadcast','presence'));
		CREATE POLICY e2e_private_write ON realtime.messages FOR INSERT TO authenticated
		WITH CHECK (topic = current_setting('realtime.topic', true)
			AND (current_setting('request.jwt.claims', true)::jsonb ->> 'sub') = 'alice'
			AND topic NOT LIKE 'readonly-%'
			AND (topic NOT LIKE 'headers-%' OR current_setting('request.headers', true)::jsonb ->> 'x-e2e-policy' = 'allowed')
			AND extension IN ('broadcast','presence'));
		CREATE POLICY e2e_private_anon_read ON realtime.messages FOR SELECT TO anon
		USING (topic = current_setting('realtime.topic', true)
			AND topic LIKE 'anon-%'
			AND extension IN ('broadcast','presence'));
		CREATE POLICY e2e_private_anon_write ON realtime.messages FOR INSERT TO anon
		WITH CHECK (topic = current_setting('realtime.topic', true)
			AND topic LIKE 'anon-%'
			AND extension IN ('broadcast','presence'));`); err != nil {
		return err
	}
	if _, err = conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS public.e2e_filter_types(
		id bigint PRIMARY KEY, score integer NOT NULL, active boolean NOT NULL,
		nullable_value text, name text NOT NULL, uid uuid NOT NULL);
		ALTER TABLE public.e2e_filter_types REPLICA IDENTITY FULL;
		GRANT SELECT ON TABLE public.e2e_filter_types TO anon, authenticated, service_role;`); err != nil {
		return err
	}
	if _, err = conn.Exec(ctx, `DO $$ BEGIN
		CREATE TYPE public.e2e_mood AS ENUM ('sad','ok','happy');
	EXCEPTION WHEN duplicate_object THEN NULL; END $$;
	DO $$ BEGIN
		CREATE DOMAIN public.e2e_positive AS integer CHECK (VALUE > 0);
	EXCEPTION WHEN duplicate_object THEN NULL; END $$;
	DO $$ BEGIN
		CREATE TYPE public.e2e_pair AS (left_value integer, right_value text);
	EXCEPTION WHEN duplicate_object THEN NULL; END $$;
	DROP TABLE IF EXISTS public.e2e_value_types;
	CREATE TABLE public.e2e_value_types(
		id bigint PRIMARY KEY, int_value integer NOT NULL, numeric_value numeric NOT NULL,
		bool_value boolean NOT NULL, text_value text NOT NULL, uid uuid NOT NULL,
		json_value jsonb NOT NULL, bytes_value bytea NOT NULL, ts_value timestamptz NOT NULL,
		int_array integer[] NOT NULL, nullable_value text,
		range_value int4range NOT NULL, enum_value public.e2e_mood NOT NULL,
		domain_value public.e2e_positive NOT NULL, composite_value public.e2e_pair NOT NULL,
		matrix_value integer[][] NOT NULL, toast_value text NOT NULL,
		date_value date NOT NULL, timestamp_value timestamp NOT NULL,
		time_value time NOT NULL, timetz_value timetz NOT NULL, interval_value interval NOT NULL,
		enum_array public.e2e_mood[] NOT NULL, domain_array public.e2e_positive[] NOT NULL,
		composite_array public.e2e_pair[] NOT NULL,
		precise_numeric numeric(60,30) NOT NULL);
		ALTER TABLE public.e2e_value_types REPLICA IDENTITY FULL;
		GRANT SELECT ON TABLE public.e2e_value_types TO anon, authenticated, service_role;`); err != nil {
		return err
	}
	if _, err = conn.Exec(ctx, `DROP TABLE IF EXISTS public.e2e_schema_changes;
		CREATE TABLE public.e2e_schema_changes(id bigint PRIMARY KEY);
		GRANT SELECT ON TABLE public.e2e_schema_changes TO anon, authenticated, service_role;
		DROP TABLE IF EXISTS public.e2e_replica_default;
		CREATE TABLE public.e2e_replica_default(id bigint PRIMARY KEY, value text NOT NULL);
		GRANT SELECT ON TABLE public.e2e_replica_default TO anon, authenticated, service_role;
		DROP TABLE IF EXISTS public.e2e_replica_index;
		CREATE TABLE public.e2e_replica_index(id bigint PRIMARY KEY, identity_value text NOT NULL, payload text NOT NULL);
		CREATE UNIQUE INDEX e2e_replica_index_identity ON public.e2e_replica_index(identity_value);
		ALTER TABLE public.e2e_replica_index REPLICA IDENTITY USING INDEX e2e_replica_index_identity;
		GRANT SELECT ON TABLE public.e2e_replica_index TO anon, authenticated, service_role;
		DROP TABLE IF EXISTS public.e2e_large_records;
		CREATE TABLE public.e2e_large_records(id bigint PRIMARY KEY, small_value text NOT NULL, large_value text NOT NULL);
		GRANT SELECT ON TABLE public.e2e_large_records TO anon, authenticated, service_role;`); err != nil {
		return err
	}
	if err = conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname='supabase_realtime' AND schemaname='public' AND tablename='e2e_rls_items')`).Scan(&published); err != nil {
		return err
	}
	if !published {
		if _, err = conn.Exec(ctx, `ALTER PUBLICATION supabase_realtime ADD TABLE public.e2e_rls_items`); err != nil {
			return err
		}
	}
	if err = conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname='supabase_realtime' AND schemaname='public' AND tablename='e2e_filter_types')`).Scan(&published); err != nil {
		return err
	}
	if !published {
		if _, err = conn.Exec(ctx, `ALTER PUBLICATION supabase_realtime ADD TABLE public.e2e_filter_types`); err != nil {
			return err
		}
	}
	if err = conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname='supabase_realtime' AND schemaname='public' AND tablename='e2e_value_types')`).Scan(&published); err != nil {
		return err
	}
	if !published {
		if _, err = conn.Exec(ctx, `ALTER PUBLICATION supabase_realtime ADD TABLE public.e2e_value_types`); err != nil {
			return err
		}
	}
	for _, table := range []string{"e2e_schema_changes", "e2e_replica_default", "e2e_replica_index", "e2e_large_records"} {
		if err = conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname='supabase_realtime' AND schemaname='public' AND tablename=$1)`, table).Scan(&published); err != nil {
			return err
		}
		if !published {
			if _, err = conn.Exec(ctx, `ALTER PUBLICATION supabase_realtime ADD TABLE `+pgx.Identifier{"public", table}.Sanitize()); err != nil {
				return err
			}
		}
	}
	databaseOnly, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+user)
	if err != nil {
		return fmt.Errorf("dial database-only channel: %w", err)
	}
	defer databaseOnly.CloseNow()
	databaseOnlyTopic := "realtime:e2e-database-only"
	databaseOnlyJoin := map[string]any{"config": map[string]any{
		"private":          false,
		"broadcast":        map[string]any{"self": false, "ack": false},
		"presence":         map[string]any{"enabled": false},
		"postgres_changes": []any{},
	}}
	if err = send(databaseOnly, []any{"database-only", "database-only", databaseOnlyTopic, "phx_join", databaseOnlyJoin}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, databaseOnly, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("database-only join: frame=%#v err=%v", reply, awaitErr)
	}
	// Native starts its dedicated Broadcast Changes replication connection
	// asynchronously and does not emit a readiness frame for channels without a
	// postgres_changes subscription. Give that connection a bounded warm-up.
	time.Sleep(time.Second)
	if _, err = conn.Exec(ctx, `SELECT realtime.send($1::jsonb,$2,$3,false)`, `{"source":"database-only"}`, "database-only", "e2e-database-only"); err != nil {
		return fmt.Errorf("database-only broadcast: %w", err)
	}
	delivery, awaitErr := awaitUserBroadcast(ctx, databaseOnly)
	var databaseOnlyPayload map[string]any
	databaseOnlyJSONErr := json.Unmarshal(delivery.Payload, &databaseOnlyPayload)
	if awaitErr != nil || databaseOnlyJSONErr != nil || delivery.Event != "database-only" || delivery.Encoding != 1 || databaseOnlyPayload["source"] != "database-only" {
		return fmt.Errorf("database-only delivery: frame=%#v err=%v", delivery, awaitErr)
	}
	c1, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+user)
	if err != nil {
		return fmt.Errorf("dial one: %w", err)
	}
	defer c1.CloseNow()
	c2, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+user)
	if err != nil {
		return fmt.Errorf("dial two: %w", err)
	}
	defer c2.CloseNow()
	if err = send(c1, []any{nil, "h1", "phoenix", "heartbeat", map[string]any{}}); err != nil {
		return err
	}
	if _, err = await(ctx, c1, "phx_reply"); err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	topic := "realtime:e2e-room"
	join := func(c *websocket.Conn, ref string) error {
		payload := map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": true}, "presence": map[string]any{"enabled": true, "key": ref}, "postgres_changes": []any{map[string]any{"event": "*", "schema": "public", "table": "e2e_items"}}}}
		if err := send(c, []any{ref, ref, topic, "phx_join", payload}); err != nil {
			return err
		}
		reply, err := await(ctx, c, "phx_reply")
		if err != nil {
			return err
		}
		if reply.Payload["status"] != "ok" || fmt.Sprint(reply.JoinRef) != ref {
			return fmt.Errorf("join rejected: %#v", reply.Payload)
		}
		return awaitJoinReady(ctx, c, ref)
	}
	if err = join(c1, "1"); err != nil {
		return fmt.Errorf("join one: %w", err)
	}
	if err = join(c2, "2"); err != nil {
		return fmt.Errorf("join two: %w", err)
	}
	if err = waitTenantHealth(ctx, base, admin, 3, true, true, true); err != nil {
		return fmt.Errorf("active tenant health: %w", err)
	}
	broadcast := map[string]any{"type": "broadcast", "event": "message", "payload": map[string]any{"text": "hello"}}
	if err = send(c1, []any{"1", "b1", topic, "broadcast", broadcast}); err != nil {
		return err
	}
	if _, err = await(ctx, c1, "phx_reply"); err != nil {
		return fmt.Errorf("broadcast ack: %w", err)
	}
	got, err := await(ctx, c2, "broadcast")
	if err != nil {
		return fmt.Errorf("broadcast delivery: %w", err)
	}
	if got.Payload["event"] != "message" {
		return fmt.Errorf("broadcast payload mismatch %#v", got.Payload)
	}
	if got.JoinRef != nil {
		return fmt.Errorf("broadcast join_ref mismatch: %#v", got.JoinRef)
	}
	clientBinaryPayload := []byte{0, 7, 8, 9, 0xff}
	clientBinaryMetadata := []byte(`{"source":"must-be-dropped"}`)
	if err = sendClientUserBroadcast(ctx, c1, "1", "binary-client", topic, "client-binary", 0, clientBinaryMetadata, clientBinaryPayload); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, c1, "phx_reply"); awaitErr != nil || fmt.Sprint(reply.Ref) != "binary-client" || reply.Payload["status"] != "ok" {
		return fmt.Errorf("client binary broadcast ack: frame=%#v err=%v", reply, awaitErr)
	}
	clientBinary, awaitErr := awaitUserBroadcast(ctx, c2)
	if awaitErr != nil {
		return fmt.Errorf("client binary broadcast delivery: %w", awaitErr)
	}
	if clientBinary.Event != "client-binary" || clientBinary.Encoding != 0 || len(clientBinary.Metadata) != 0 || !bytes.Equal(clientBinary.Payload, clientBinaryPayload) {
		return fmt.Errorf("client binary broadcast contract mismatch: %#v", clientBinary)
	}
	for i, payload := range [][]byte{{4, 3, 2, 1, 0}, {}} {
		ref := fmt.Sprintf("binary-push-%d", i)
		if err = sendClientBinaryPush(ctx, c1, "1", ref, topic, "broadcast", payload); err != nil {
			return err
		}
		if reply, awaitErr := await(ctx, c1, "phx_reply"); awaitErr != nil || fmt.Sprint(reply.Ref) != ref || reply.Payload["status"] != "ok" {
			return fmt.Errorf("client type-0 binary ack %d: frame=%#v err=%v", i, reply, awaitErr)
		}
		binaryTopic, binaryEvent, delivered, awaitErr := awaitBinaryBroadcast(ctx, c2)
		if awaitErr != nil || binaryTopic != topic || binaryEvent != "broadcast" || !bytes.Equal(delivered, payload) {
			return fmt.Errorf("client type-0 binary delivery %d: topic=%q event=%q payload=%v err=%v", i, binaryTopic, binaryEvent, delivered, awaitErr)
		}
	}
	presence := map[string]any{"type": "presence", "event": "TRACK", "payload": map[string]any{"name": "Ada"}}
	if err = send(c1, []any{"1", "p1", topic, "presence", presence}); err != nil {
		return err
	}
	if presenceFrame, awaitErr := await(ctx, c2, "presence_diff"); awaitErr != nil {
		return fmt.Errorf("presence diff: %w", awaitErr)
	} else if presenceFrame.JoinRef != nil {
		return fmt.Errorf("presence join_ref mismatch: %#v", presenceFrame.JoinRef)
	}
	if status, raw, err := request(ctx, "GET", httpURL+"/api/ping", "", nil, nil); err != nil || status != 200 {
		return fmt.Errorf("tenant ping status=%d err=%v body=%s", status, err, raw)
	}
	if err = testPrivateChannelPolicies(ctx, wsBase, httpURL, tenantSecret, adminDB); err != nil {
		return err
	}
	if err = testPrivateAuthorizationFailures(ctx, httpURL, tenantSecret, adminDB); err != nil {
		return err
	}
	if status, raw, err := requestContentType(ctx, "POST", httpURL+"/api/broadcast/e2e-room/events/invalid", user, "text/plain", []byte("payload")); err != nil || status != http.StatusUnsupportedMediaType || string(raw) != `{"error":"Unsupported Media Type. Use application/json or application/octet-stream"}` {
		return fmt.Errorf("unsupported content type status=%d err=%v body=%s", status, err, raw)
	}
	if status, raw, err := requestContentType(ctx, "POST", httpURL+"/api/broadcast/e2e-room/events/null", user, "application/json", []byte("null")); err != nil || status != http.StatusAccepted {
		return fmt.Errorf("null single broadcast status=%d err=%v body=%s", status, err, raw)
	}
	invalidBatch := map[string]any{"messages": []any{
		map[string]any{"topic": "e2e-room", "event": "valid", "payload": map[string]any{"ok": true}},
		map[string]any{"topic": "", "event": "invalid", "payload": map[string]any{"ok": false}},
	}}
	if status, raw, err := request(ctx, "POST", httpURL+"/api/broadcast", user, invalidBatch, nil); err != nil || status != http.StatusUnprocessableEntity {
		return fmt.Errorf("atomic batch validation status=%d err=%v body=%s", status, err, raw)
	}
	if err = testLongPoll(ctx, httpURL, user); err != nil {
		return err
	}
	if err = testLongPollV1(ctx, httpURL, user); err != nil {
		return err
	}
	batch := map[string]any{"messages": []any{map[string]any{"topic": "e2e-room", "event": "http", "payload": map[string]any{"source": "batch"}}}}
	if status, raw, err := request(ctx, "POST", httpURL+"/api/broadcast", user, batch, nil); err != nil || status != 202 {
		return fmt.Errorf("batch status=%d err=%v body=%s", status, err, raw)
	}
	if httpBroadcast, awaitErr := await(ctx, c1, "broadcast"); awaitErr != nil {
		return fmt.Errorf("HTTP broadcast: %w", awaitErr)
	} else if httpBroadcast.JoinRef != nil {
		return fmt.Errorf("HTTP broadcast join_ref mismatch: %#v", httpBroadcast.JoinRef)
	}
	if status, raw, err := request(ctx, "POST", httpURL+"/api/broadcast/e2e-room/events/single-json", user, map[string]any{"source": "single"}, nil); err != nil || status != 202 {
		return fmt.Errorf("single broadcast status=%d err=%v body=%s", status, err, raw)
	}
	binary, err := awaitUserBroadcast(ctx, c1)
	if err != nil {
		return fmt.Errorf("single broadcast binary delivery: %w", err)
	}
	if binary.Event != "single-json" || binary.Encoding != 1 || !strings.Contains(string(binary.Payload), `"source":"single"`) {
		return fmt.Errorf("single broadcast binary contract mismatch: %#v", binary)
	}
	octets := []byte{0, 1, 2, 3, 0xff, 'g', 'o'}
	if status, raw, err := requestContentType(ctx, "POST", httpURL+"/api/broadcast/e2e-room/events/single-binary", user, "application/octet-stream; version=1", octets); err != nil || status != http.StatusAccepted {
		return fmt.Errorf("single octet-stream broadcast status=%d err=%v body=%s", status, err, raw)
	}
	binary, err = awaitUserBroadcast(ctx, c1)
	if err != nil {
		return fmt.Errorf("single octet-stream broadcast delivery: %w", err)
	}
	if binary.Event != "single-binary" || binary.Encoding != 0 || !bytes.Equal(binary.Payload, octets) {
		return fmt.Errorf("single octet-stream contract mismatch: %#v", binary)
	}
	if _, err = conn.Exec(ctx, `SELECT realtime.send($1::jsonb,$2,$3,false)`, `{"source":"database"}`, "database-json", "e2e-room"); err != nil {
		return fmt.Errorf("public database JSON broadcast: %w", err)
	}
	databaseJSON, err := awaitUserBroadcast(ctx, c1)
	var databaseJSONPayload map[string]any
	jsonErr := json.Unmarshal(databaseJSON.Payload, &databaseJSONPayload)
	var databaseJSONMetadata map[string]any
	metadataErr := json.Unmarshal(databaseJSON.Metadata, &databaseJSONMetadata)
	if err != nil || jsonErr != nil || metadataErr != nil || databaseJSON.Event != "database-json" || databaseJSON.Encoding != 1 || databaseJSONPayload["source"] != "database" || databaseJSONMetadata["id"] == nil {
		return fmt.Errorf("public database JSON delivery: frame=%#v err=%v", databaseJSON, err)
	}
	for index, databasePayload := range [][]byte{{0, 1, 2, 0xff}, {}} {
		event := fmt.Sprintf("database-binary-%d", index)
		if _, err = conn.Exec(ctx, `SELECT realtime.send_binary($1::bytea,$2,$3,false)`, databasePayload, event, "e2e-room"); err != nil {
			return fmt.Errorf("public database binary broadcast %d: %w", index, err)
		}
		databaseBinary, awaitErr := awaitUserBroadcast(ctx, c1)
		var databaseBinaryMetadata map[string]any
		metadataErr := json.Unmarshal(databaseBinary.Metadata, &databaseBinaryMetadata)
		if awaitErr != nil || metadataErr != nil || databaseBinary.Event != event || databaseBinary.Encoding != 0 || !bytes.Equal(databaseBinary.Payload, databasePayload) || databaseBinaryMetadata["id"] == nil {
			return fmt.Errorf("public database binary delivery %d: frame=%#v err=%v", index, databaseBinary, awaitErr)
		}
	}
	changeID := time.Now().UnixNano()
	if _, err = conn.Exec(ctx, `INSERT INTO public.e2e_items(id,value) VALUES($1,$2)`, changeID, "from-wal"); err != nil {
		return err
	}
	change, err := await(ctx, c1, "postgres_changes")
	if err != nil {
		return fmt.Errorf("postgres changes: %w", err)
	}
	data, _ := change.Payload["data"].(map[string]any)
	if data["type"] != "INSERT" {
		return fmt.Errorf("change mismatch %#v", change.Payload)
	}
	if change.JoinRef != nil {
		return fmt.Errorf("postgres_changes join_ref mismatch: %#v", change.JoinRef)
	}
	columns, _ := data["columns"].([]any)
	if len(columns) != 2 || data["record"] == nil || data["commit_timestamp"] == nil {
		return fmt.Errorf("change contract mismatch %#v", change.Payload)
	}
	if _, err = conn.Exec(ctx, `UPDATE public.e2e_items SET value='from-wal-updated' WHERE id=$1`, changeID); err != nil {
		return err
	}
	updated, err := await(ctx, c1, "postgres_changes")
	if err != nil {
		return fmt.Errorf("postgres update: %w", err)
	}
	updatedData, _ := updated.Payload["data"].(map[string]any)
	updatedRecord, _ := updatedData["record"].(map[string]any)
	if updatedData["type"] != "UPDATE" || updatedRecord["value"] != "from-wal-updated" || updatedData["old_record"] == nil {
		return fmt.Errorf("update contract mismatch %#v", updated.Payload)
	}
	if _, err = conn.Exec(ctx, `DELETE FROM public.e2e_items WHERE id=$1`, changeID); err != nil {
		return err
	}
	deleted, err := await(ctx, c1, "postgres_changes")
	if err != nil {
		return fmt.Errorf("postgres delete: %w", err)
	}
	deletedData, _ := deleted.Payload["data"].(map[string]any)
	if deletedData["type"] != "DELETE" || deletedData["old_record"] == nil {
		return fmt.Errorf("delete contract mismatch %#v", deleted.Payload)
	}
	truncateMarkerID := time.Now().UnixNano()
	truncateTx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	if _, err = truncateTx.Exec(ctx, `TRUNCATE TABLE public.e2e_items`); err == nil {
		_, err = truncateTx.Exec(ctx, `INSERT INTO public.e2e_items(id,value) VALUES($1,'after-truncate')`, truncateMarkerID)
	}
	if err == nil {
		err = truncateTx.Commit(ctx)
	} else {
		_ = truncateTx.Rollback(ctx)
	}
	if err != nil {
		return err
	}
	afterTruncate, err := await(ctx, c1, "postgres_changes")
	if err != nil {
		return fmt.Errorf("postgres insert after truncate: %w", err)
	}
	afterTruncateData, _ := afterTruncate.Payload["data"].(map[string]any)
	afterTruncateRecord, _ := afterTruncateData["record"].(map[string]any)
	if afterTruncateData["type"] != "INSERT" || afterTruncateRecord["value"] != "after-truncate" {
		return fmt.Errorf("TRUNCATE must not surface before following INSERT: %#v", afterTruncate.Payload)
	}
	cFilter, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+user)
	if err != nil {
		return fmt.Errorf("dial filter client: %w", err)
	}
	defer cFilter.CloseNow()
	filterTopic := "realtime:e2e-filter"
	filterJoin := map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{map[string]any{"event": "INSERT", "schema": "public", "table": "e2e_items", "filter": "value=eq.filter-match", "select": []string{"id"}}}}}
	if err = send(cFilter, []any{"filter", "filter", filterTopic, "phx_join", filterJoin}); err != nil {
		return err
	}
	if reply, err := await(ctx, cFilter, "phx_reply"); err != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("filter join: reply=%#v err=%v", reply.Payload, err)
	}
	if err = awaitPostgresReady(ctx, cFilter); err != nil {
		return fmt.Errorf("filter subscription: %w", err)
	}
	filterID := time.Now().UnixNano()
	if _, err = conn.Exec(ctx, `INSERT INTO public.e2e_items(id,value) VALUES($1,'filter-miss'),($2,'filter-match')`, filterID, filterID+1); err != nil {
		return err
	}
	filtered, err := await(ctx, cFilter, "postgres_changes")
	if err != nil {
		return fmt.Errorf("filtered postgres change: %w", err)
	}
	filteredData, _ := filtered.Payload["data"].(map[string]any)
	filteredRecord, _ := filteredData["record"].(map[string]any)
	if len(filteredRecord) != 1 || filteredRecord["id"] == nil || filteredRecord["value"] != nil {
		return fmt.Errorf("filter/select contract mismatch %#v", filtered.Payload)
	}
	if err = testCDCFilterOperators(ctx, wsBase, user, conn); err != nil {
		return err
	}
	if err = testCDCValueTypes(ctx, wsBase, user, conn); err != nil {
		return err
	}
	if err = testCDCMaxRecordBytes(ctx, wsBase, user, conn); err != nil {
		return err
	}
	if err = testCDCSchemaAndReplicaIdentity(ctx, wsBase, user, conn); err != nil {
		return err
	}
	if err = testMultipleCDCSubscriptions(ctx, wsBase, user, conn); err != nil {
		return err
	}
	if err = testCDCTransactionChunking(ctx, wsBase, user, conn); err != nil {
		return err
	}
	alice := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "alice", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	c3, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+alice)
	if err != nil {
		return fmt.Errorf("dial RLS client: %w", err)
	}
	defer c3.CloseNow()
	rlsTopic := "realtime:e2e-rls"
	rlsJoin := map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{map[string]any{"event": "INSERT", "schema": "public", "table": "e2e_rls_items"}}}}
	if err = send(c3, []any{"rls", "rls", rlsTopic, "phx_join", rlsJoin}); err != nil {
		return err
	}
	if reply, err := await(ctx, c3, "phx_reply"); err != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("RLS join: reply=%#v err=%w", reply.Payload, err)
	}
	if err = awaitPostgresReady(ctx, c3); err != nil {
		return fmt.Errorf("RLS subscription: %w", err)
	}
	baseID := time.Now().UnixNano()
	if _, err = conn.Exec(ctx, `INSERT INTO public.e2e_rls_items(id,owner_id,value) VALUES($1,'bob','hidden'),($2,'alice','visible')`, baseID, baseID+1); err != nil {
		return err
	}
	rlsChange, err := await(ctx, c3, "postgres_changes")
	if err != nil {
		return fmt.Errorf("RLS postgres changes: %w", err)
	}
	rlsData, _ := rlsChange.Payload["data"].(map[string]any)
	rlsRecord, _ := rlsData["record"].(map[string]any)
	if rlsRecord["owner_id"] != "alice" || rlsRecord["value"] != "visible" {
		return fmt.Errorf("CDC RLS leaked or projected the wrong row: %#v", rlsChange.Payload)
	}
	replayChannel := "replay-" + fmt.Sprint(baseID)
	replaySince := time.Now().Add(-time.Minute).UnixMilli()
	if _, err = conn.Exec(ctx, `SELECT realtime.send($1::jsonb,$2,$3,true)`, `{"stored":true}`, "database", replayChannel); err != nil {
		return fmt.Errorf("database broadcast seed: %w", err)
	}
	c4, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+user)
	if err != nil {
		return fmt.Errorf("dial replay client: %w", err)
	}
	defer c4.CloseNow()
	replayTopic := "realtime:" + replayChannel
	replayJoin := map[string]any{"config": map[string]any{"private": true, "broadcast": map[string]any{"self": false, "ack": false, "replay": map[string]any{"since": replaySince, "limit": 25}}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{}}}
	if err = send(c4, []any{"replay", "replay", replayTopic, "phx_join", replayJoin}); err != nil {
		return err
	}
	if reply, err := await(ctx, c4, "phx_reply"); err != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("replay join: reply=%#v err=%v", reply.Payload, err)
	}
	replayed, err := await(ctx, c4, "broadcast")
	if err != nil {
		return fmt.Errorf("replay delivery: %w", err)
	}
	meta, _ := replayed.Payload["meta"].(map[string]any)
	if meta["replayed"] != true || replayed.Payload["event"] != "database" {
		return fmt.Errorf("replay contract mismatch: %#v", replayed.Payload)
	}
	if err = testV1(ctx, wsBase, user, tenantSecret); err != nil {
		return err
	}
	if err = testProtocolErrors(ctx, wsBase, user, tenantSecret); err != nil {
		return err
	}
	if err = testJWKSSelection(ctx, base, wsBase, admin, user, tenantSecret); err != nil {
		return err
	}
	if err = assertCoreMetrics(ctx, base, admin); err != nil {
		return err
	}
	if err = testDatabaseBroadcastAdmission(ctx, base, wsBase, admin, user, conn); err != nil {
		return err
	}
	if err = testTenantDatabaseCapacity(ctx, base, httpURL, wsBase, admin, tenantSecret); err != nil {
		return err
	}
	if err = testUnavailablePrivateDatabase(ctx, base, wsBase, admin, tenantSecret, adminDB); err != nil {
		return err
	}
	if err = testAuthorizationPoolExhaustion(ctx, httpURL, tenantSecret, adminDB); err != nil {
		return err
	}
	return nil
}

func testTenantDatabaseCapacity(ctx context.Context, base, httpURL, wsBase, admin, tenantSecret string) error {
	upsert := func(upsertCtx context.Context, constrained bool) error {
		settings := map[string]any{
			"region": "local", "db_host": env("TENANT_DB_HOST", "localhost"), "db_port": "5432", "db_name": "postgres",
			"db_user": "postgres", "db_password": "postgres", "db_user_realtime": "supabase_realtime_admin", "db_pass_realtime": "postgres",
			"ssl_enforced": false, "publication": "supabase_realtime", "slot_name": "supabase_realtime_replication_slot", "poll_max_changes": 25,
			"db_queue_target": 100,
		}
		if constrained {
			settings["db_pool"] = 100
			settings["subs_pool_size"] = 100
		}
		body := map[string]any{"tenant": map[string]any{
			"external_id": "tenant-one", "jwt_secret": tenantSecret,
			"max_events_per_second": 100000, "max_joins_per_second": 100000,
			"max_payload_size_in_kb": 3000, "max_concurrent_users": 1000,
			"extensions": []any{map[string]any{"type": "postgres_cdc_rls", "settings": settings}},
		}}
		status, raw, err := request(upsertCtx, http.MethodPost, base+"/api/tenants", admin, body, nil)
		if err != nil || status != http.StatusOK {
			return fmt.Errorf("tenant capacity config upsert status=%d err=%v body=%s", status, err, raw)
		}
		status, raw, err = request(upsertCtx, http.MethodPost, base+"/api/tenants/tenant-one/reload", admin, nil, nil)
		if err != nil || status != http.StatusNoContent {
			return fmt.Errorf("tenant capacity config reload status=%d err=%v body=%s", status, err, raw)
		}
		return nil
	}
	restored := false
	restore := func(restoreCtx context.Context) error {
		return upsert(restoreCtx, false)
	}
	defer func() {
		if !restored {
			restoreCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			_ = restore(restoreCtx)
		}
	}()
	if err := upsert(ctx, true); err != nil {
		return fmt.Errorf("install tenant database capacity fixture: %w", err)
	}
	token := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "alice", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	probeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for {
		status, raw, err := request(probeCtx, http.MethodPost, httpURL+"/api/broadcast/e2e-db-capacity/events/private-http?private=true", token, map[string]any{"failure": "database-capacity"}, nil)
		message := responseMessage(raw)
		if err == nil && status == http.StatusUnprocessableEntity && message == "Tenant database has too many connections" {
			break
		}
		// Native reload broadcasts disconnect asynchronously. An already-running
		// tenant connection can authorize one last request before it exits; only
		// the subsequent capacity error is the state under test.
		if err == nil && status == http.StatusAccepted {
			select {
			case <-probeCtx.Done():
				return fmt.Errorf("tenant database capacity response did not settle: %w", probeCtx.Err())
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}
		if err != nil || status != http.StatusUnprocessableEntity || message != "Tenant database initializing" && message != "Tenant database connection initializing" && message != "Tenant database unavailable" && message != "Connect rate limit reached" {
			return fmt.Errorf("tenant database capacity response status=%d err=%v body=%s", status, err, raw)
		}
		select {
		case <-probeCtx.Done():
			return fmt.Errorf("tenant database capacity response did not settle: %w", probeCtx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("tenant database capacity socket dial: %w", err)
	}
	join := map[string]any{"config": map[string]any{
		"private": true, "broadcast": map[string]any{"self": false, "ack": false},
		"presence": map[string]any{"enabled": false}, "postgres_changes": []any{},
	}}
	if err = send(client, []any{"capacity", "capacity", "realtime:e2e-db-capacity", "phx_join", join}); err != nil {
		client.CloseNow()
		return err
	}
	reply, err := await(ctx, client, "phx_reply")
	client.CloseNow()
	const capacityReason = "DatabaseLackOfConnections: Database can't accept more connections, Realtime won't connect"
	response, _ := reply.Payload["response"].(map[string]any)
	if err != nil || reply.Payload["status"] != "error" || response["reason"] != capacityReason {
		return fmt.Errorf("tenant database capacity join response frame=%#v err=%v", reply, err)
	}
	if err := restore(ctx); err != nil {
		return fmt.Errorf("restore tenant database capacity fixture: %w", err)
	}
	restored = true
	return nil
}

func testPrivateAuthorizationFailures(ctx context.Context, httpURL, tenantSecret string, database *pgx.Conn) error {
	aliceToken := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "alice", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	cleanupCancellation := func(cleanupCtx context.Context) {
		_, _ = database.Exec(cleanupCtx, `DROP POLICY IF EXISTS e2e_query_cancel_read ON realtime.messages;
			DROP POLICY IF EXISTS e2e_query_cancel_write ON realtime.messages;
			DROP FUNCTION IF EXISTS public.e2e_auth_query_canceled()`)
	}
	cleanupCancellation(ctx)
	if _, err := database.Exec(ctx, `CREATE FUNCTION public.e2e_auth_query_canceled() RETURNS boolean
		LANGUAGE plpgsql VOLATILE AS $$
		BEGIN
			RAISE EXCEPTION 'canceling statement due to user request' USING ERRCODE = '57014';
		END
		$$;
		CREATE POLICY e2e_query_cancel_read ON realtime.messages AS RESTRICTIVE FOR SELECT TO authenticated
			USING (CASE WHEN current_setting('realtime.topic', true) = 'e2e-query-canceled' THEN public.e2e_auth_query_canceled() ELSE true END);
		CREATE POLICY e2e_query_cancel_write ON realtime.messages AS RESTRICTIVE FOR INSERT TO authenticated
			WITH CHECK (CASE WHEN current_setting('realtime.topic', true) = 'e2e-query-canceled' THEN public.e2e_auth_query_canceled() ELSE true END)`); err != nil {
		return fmt.Errorf("install query-canceled authorization fixture: %w", err)
	}
	cancellationCleaned := false
	defer func() {
		if !cancellationCleaned {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cleanupCancellation(cleanupCtx)
		}
	}()
	status, raw, err := request(ctx, http.MethodPost, httpURL+"/api/broadcast/e2e-query-canceled/events/private-http?private=true", aliceToken, map[string]any{"failure": "query-canceled"}, nil)
	if err != nil || status != http.StatusUnprocessableEntity || responseMessage(raw) != "Query canceled" {
		return fmt.Errorf("private query-canceled response status=%d err=%v body=%s", status, err, raw)
	}
	cleanupCancellation(ctx)
	cancellationCleaned = true
	var relkind string
	if err = database.QueryRow(ctx, `SELECT relkind::text FROM pg_class WHERE oid='realtime.messages'::regclass`).Scan(&relkind); err != nil {
		return fmt.Errorf("inspect messages relation kind: %w", err)
	}
	// The legacy local E2E volume predates the native partitioned schema. The
	// same runner exercises this branch against native and against Go connected
	// to a native-migrated database.
	if relkind != "p" {
		return nil
	}
	var partition string
	if err = database.QueryRow(ctx, `SELECT c.relname
		FROM pg_class c JOIN pg_inherits i ON i.inhrelid=c.oid
		WHERE i.inhparent='realtime.messages'::regclass
		AND c.relname='messages_' || to_char(timezone('utc', now()), 'YYYY_MM_DD')`).Scan(&partition); err != nil {
		return fmt.Errorf("find current messages partition: %w", err)
	}
	var lower, upper time.Time
	if err = database.QueryRow(ctx, `SELECT date_trunc('day', timezone('utc', now())), date_trunc('day', timezone('utc', now())) + interval '1 day'`).Scan(&lower, &upper); err != nil {
		return fmt.Errorf("load current messages partition bounds: %w", err)
	}
	partitionIdent := pgx.Identifier{"realtime", partition}.Sanitize()
	if _, err = database.Exec(ctx, `ALTER TABLE realtime.messages DETACH PARTITION `+partitionIdent); err != nil {
		return fmt.Errorf("detach current messages partition: %w", err)
	}
	attach := func(attachCtx context.Context) error {
		lowerBound := lower.UTC().Format("2006-01-02 15:04:05")
		upperBound := upper.UTC().Format("2006-01-02 15:04:05")
		_, attachErr := database.Exec(attachCtx, `ALTER TABLE realtime.messages ATTACH PARTITION `+partitionIdent+` FOR VALUES FROM ('`+lowerBound+`') TO ('`+upperBound+`')`)
		return attachErr
	}
	attached := false
	defer func() {
		if !attached {
			attachCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_ = attach(attachCtx)
		}
	}()
	status, raw, err = request(ctx, http.MethodPost, httpURL+"/api/broadcast/e2e-missing-partition/events/private-http?private=true", aliceToken, map[string]any{"failure": "missing-partition"}, nil)
	if attachErr := attach(ctx); attachErr != nil {
		return fmt.Errorf("restore current messages partition: %w", attachErr)
	}
	attached = true
	if err != nil || status != http.StatusUnprocessableEntity || responseMessage(raw) != "Missing messages partition" {
		return fmt.Errorf("private missing-partition response status=%d err=%v body=%s", status, err, raw)
	}
	return nil
}

func testAuthorizationPoolExhaustion(ctx context.Context, httpURL, tenantSecret string, database *pgx.Conn) error {
	token := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "alice", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	cleanup := func(cleanupCtx context.Context) {
		_, _ = database.Exec(cleanupCtx, `DROP POLICY IF EXISTS e2e_pool_block_write ON realtime.messages;
			DROP FUNCTION IF EXISTS public.e2e_auth_pool_block()`)
	}
	cleanup(ctx)
	if _, err := database.Exec(ctx, `CREATE FUNCTION public.e2e_auth_pool_block() RETURNS boolean
		LANGUAGE plpgsql VOLATILE AS $$
		BEGIN
			PERFORM pg_sleep(5);
			RETURN true;
		END
		$$;
		CREATE POLICY e2e_pool_block_write ON realtime.messages AS RESTRICTIVE FOR INSERT TO authenticated
			WITH CHECK (CASE WHEN current_setting('realtime.topic', true) = 'e2e-pool-block' THEN public.e2e_auth_pool_block() ELSE true END)`); err != nil {
		return fmt.Errorf("install authorization pool exhaustion fixture: %w", err)
	}
	type result struct {
		status int
		raw    []byte
		err    error
	}
	blocking := make(chan result, 1)
	blockingDone := false
	go func() {
		status, raw, err := request(ctx, http.MethodPost, httpURL+"/api/broadcast/e2e-pool-block/events/private-http?private=true", token, map[string]any{"fixture": "pool-block"}, nil)
		blocking <- result{status: status, raw: raw, err: err}
	}()
	defer func() {
		if !blockingDone {
			select {
			case <-blocking:
			case <-time.After(6 * time.Second):
			}
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cleanup(cleanupCtx)
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		var sleeping bool
		if err := database.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM pg_stat_activity
			WHERE application_name='realtime_connect' AND wait_event='PgSleep')`).Scan(&sleeping); err != nil {
			return fmt.Errorf("inspect blocked authorization connection: %w", err)
		}
		if sleeping {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("authorization pool fixture never occupied the realtime_connect connection")
		}
		time.Sleep(20 * time.Millisecond)
	}
	status, raw, err := request(ctx, http.MethodPost, httpURL+"/api/broadcast/e2e-pool-wait/events/private-http?private=true", token, map[string]any{"fixture": "pool-wait"}, nil)
	if err != nil || status != http.StatusTooManyRequests || responseMessage(raw) != "Connection pool exhausted" {
		return fmt.Errorf("authorization pool exhaustion response status=%d err=%v body=%s", status, err, raw)
	}
	blocked := <-blocking
	blockingDone = true
	if blocked.err != nil || blocked.status != http.StatusAccepted {
		return fmt.Errorf("blocking authorization response status=%d err=%v body=%s", blocked.status, blocked.err, blocked.raw)
	}
	status, raw, err = request(ctx, http.MethodPost, httpURL+"/api/broadcast/e2e-pool-guard/events/private-http?private=true", token, map[string]any{"fixture": "pool-guard"}, nil)
	if err != nil || status != http.StatusTooManyRequests || responseMessage(raw) != "Connection pool exhausted" {
		return fmt.Errorf("authorization error-window guard status=%d err=%v body=%s", status, err, raw)
	}
	recoveryCtx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	for {
		status, raw, err = request(recoveryCtx, http.MethodPost, httpURL+"/api/broadcast/e2e-pool-recovered/events/private-http?private=true", token, map[string]any{"fixture": "pool-recovered"}, nil)
		if err == nil && status == http.StatusAccepted {
			break
		}
		if err != nil || status != http.StatusTooManyRequests || responseMessage(raw) != "Connection pool exhausted" {
			return fmt.Errorf("authorization error-window recovery status=%d err=%v body=%s", status, err, raw)
		}
		select {
		case <-recoveryCtx.Done():
			return fmt.Errorf("authorization error window did not recover: %w", recoveryCtx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	cleanup(ctx)
	return nil
}

func responseMessage(raw []byte) string {
	var response map[string]any
	if json.Unmarshal(raw, &response) != nil {
		return ""
	}
	message, _ := response["message"].(string)
	return message
}

func testUnavailablePrivateDatabase(ctx context.Context, base, wsBase, admin, tenantSecret string, database *pgx.Conn) error {
	externalID := "tenant-unavailable"
	if _, err := database.Exec(ctx, `DELETE FROM _realtime.tenants WHERE external_id=$1`, externalID); err != nil {
		return fmt.Errorf("clear unavailable-db tenant fixture: %w", err)
	}
	if _, err := database.Exec(ctx, `INSERT INTO _realtime.tenants
		SELECT (jsonb_populate_record(NULL::_realtime.tenants,
			to_jsonb(source) || jsonb_build_object('id',$1::uuid,'name',$2::text,'external_id',$2::text))).*
		FROM _realtime.tenants AS source WHERE external_id='tenant-one'`, uuid.New(), externalID); err != nil {
		return fmt.Errorf("install unavailable-db tenant fixture: %w", err)
	}
	defer func() {
		status, _, _ := request(context.Background(), http.MethodDelete, base+"/api/tenants/"+externalID, admin, nil, nil)
		if status != http.StatusNoContent {
			_, _ = database.Exec(context.Background(), `DELETE FROM _realtime.tenants WHERE external_id=$1`, externalID)
		}
	}()
	var templateRaw []byte
	if err := database.QueryRow(ctx, `SELECT settings FROM _realtime.extensions WHERE tenant_external_id='tenant-one' AND type='postgres_cdc_rls' LIMIT 1`).Scan(&templateRaw); err != nil {
		return fmt.Errorf("load unavailable-db extension template: %w", err)
	}
	var settings map[string]any
	if err := json.Unmarshal(templateRaw, &settings); err != nil {
		return fmt.Errorf("decode unavailable-db extension template: %w", err)
	}
	encryptedPort, err := encryptNativeFixture("1", env("DB_ENC_KEY", "1234567890123456"))
	if err != nil {
		return err
	}
	settings["db_port"] = encryptedPort
	settings["slot_name"] = "supabase_realtime_unavailable_slot"
	settingsRaw, _ := json.Marshal(settings)
	if _, err = database.Exec(ctx, `INSERT INTO _realtime.extensions(id,type,tenant_external_id,settings,inserted_at,updated_at) VALUES($1,'postgres_cdc_rls',$2,$3::jsonb,now(),now())`, uuid.New(), externalID, settingsRaw); err != nil {
		return fmt.Errorf("install unavailable-db extension fixture: %w", err)
	}
	status, raw, err := request(ctx, http.MethodPost, base+"/api/tenants/"+externalID+"/reload", admin, nil, nil)
	if err != nil || status != http.StatusNoContent {
		return fmt.Errorf("reload unavailable-db tenant status=%d err=%v body=%s", status, err, raw)
	}
	parsedEndpoint, err := url.Parse(wsBase)
	if err != nil {
		return err
	}
	tenantHost := strings.Replace(parsedEndpoint.Host, "tenant-one.", externalID+".", 1)
	token := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "alice", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	for {
		status, raw, err = requestHost(ctx, http.MethodPost, base+"/api/broadcast/unavailable-db/events/private-http?private=true", tenantHost, token, map[string]any{"failure": "database-unavailable"})
		message := responseMessage(raw)
		if err == nil && status == http.StatusUnprocessableEntity && message == "Tenant database unavailable" {
			break
		}
		if err != nil || status != http.StatusUnprocessableEntity || message != "Tenant database initializing" && message != "Tenant database connection initializing" && message != "Connect rate limit reached" {
			return fmt.Errorf("unavailable-db private HTTP response status=%d err=%v body=%s", status, err, raw)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("unavailable-db private HTTP did not settle: %w", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	// Native counts failed connection starts in one-second buckets and rejects
	// subsequent starts after three errors in a rolling five-second window.
	// Add two more failures after the first settled unavailable response, let
	// the current bucket complete, and assert the exact follow-on contract.
	for attempt := 0; attempt < 2; attempt++ {
		status, raw, err = requestHost(ctx, http.MethodPost, base+"/api/broadcast/unavailable-db/events/private-http?private=true", tenantHost, token, map[string]any{"failure": "database-unavailable-rate"})
		if err != nil || status != http.StatusUnprocessableEntity || responseMessage(raw) != "Tenant database unavailable" {
			return fmt.Errorf("unavailable-db connection error %d status=%d err=%v body=%s", attempt+2, status, err, raw)
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(1100 * time.Millisecond):
	}
	status, raw, err = requestHost(ctx, http.MethodPost, base+"/api/broadcast/unavailable-db/events/private-http?private=true", tenantHost, token, map[string]any{"failure": "database-connect-rate"})
	if err != nil || status != http.StatusUnprocessableEntity || responseMessage(raw) != "Connect rate limit reached" {
		return fmt.Errorf("unavailable-db connect-rate response status=%d err=%v body=%s", status, err, raw)
	}
	client, _, err := websocket.Dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token, &websocket.DialOptions{Host: tenantHost})
	if err != nil {
		return fmt.Errorf("unavailable-db socket dial: %w", err)
	}
	client.SetReadLimit(2 * 1024 * 1024)
	defer client.CloseNow()
	join := map[string]any{"config": map[string]any{
		"private": true, "broadcast": map[string]any{"self": false, "ack": true},
		"presence": map[string]any{"enabled": false}, "postgres_changes": []any{},
	}}
	if err = send(client, []any{"unavailable-db", "unavailable-db", "realtime:unavailable-db", "phx_join", join}); err != nil {
		return err
	}
	reply, err := await(ctx, client, "phx_reply")
	response, _ := reply.Payload["response"].(map[string]any)
	const connectRateReason = "DatabaseConnectionRateLimitReached: Too many database connections attempts per second"
	if err != nil || reply.Payload["status"] != "error" || response["reason"] != connectRateReason {
		return fmt.Errorf("connect-rate-limited tenant database did not reject private join: frame=%#v err=%v", reply, err)
	}
	recoveryCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	for {
		status, raw, err = requestHost(recoveryCtx, http.MethodPost, base+"/api/broadcast/unavailable-db/events/private-http?private=true", tenantHost, token, map[string]any{"failure": "database-connect-rate-recovery"})
		message := responseMessage(raw)
		if err == nil && status == http.StatusUnprocessableEntity && message == "Tenant database unavailable" {
			break
		}
		if err != nil || status != http.StatusUnprocessableEntity || message != "Connect rate limit reached" {
			return fmt.Errorf("unavailable-db connect-rate recovery status=%d err=%v body=%s", status, err, raw)
		}
		select {
		case <-recoveryCtx.Done():
			return fmt.Errorf("unavailable-db connect-rate did not recover: %w", recoveryCtx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	return nil
}

func encryptNativeFixture(value, key string) (string, error) {
	block, err := aes.NewCipher([]byte(key))
	if err != nil {
		return "", fmt.Errorf("fixture encryption key: %w", err)
	}
	pad := aes.BlockSize - len(value)%aes.BlockSize
	plain := append([]byte(value), bytes.Repeat([]byte{byte(pad)}, pad)...)
	ciphertext := make([]byte, len(plain))
	for offset := 0; offset < len(plain); offset += aes.BlockSize {
		block.Encrypt(ciphertext[offset:offset+aes.BlockSize], plain[offset:offset+aes.BlockSize])
	}
	return base64.StdEncoding.EncodeToString(ciphertext), nil
}

func waitTenantHealth(ctx context.Context, base, admin string, connected int, dbConnected, replicationConnected, healthy bool) error {
	deadline := time.Now().Add(10 * time.Second)
	var last []byte
	for time.Now().Before(deadline) {
		status, raw, err := request(ctx, http.MethodGet, base+"/api/tenants/tenant-one/health", admin, nil, nil)
		last = raw
		if err == nil && status == http.StatusOK {
			var response struct {
				Data map[string]any `json:"data"`
			}
			if json.Unmarshal(raw, &response) == nil && len(response.Data) == 6 &&
				intValue(response.Data["connected_cluster"]) == connected &&
				response.Data["db_connected"] == dbConnected &&
				response.Data["replication_connected"] == replicationConnected &&
				response.Data["healthy"] == healthy && response.Data["region"] == "local" && fmt.Sprint(response.Data["node"]) != "" {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("wanted connected=%d db=%t replication=%t healthy=%t, last=%s", connected, dbConnected, replicationConnected, healthy, last)
}

func intValue(value any) int {
	switch value := value.(type) {
	case float64:
		return int(value)
	case json.Number:
		parsed, _ := value.Int64()
		return int(parsed)
	case int:
		return value
	default:
		return -1
	}
}

func testPrivateChannelPolicies(ctx context.Context, wsBase, httpURL, tenantSecret string, database *pgx.Conn) error {
	aliceToken := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "alice", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	bobToken := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "bob", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	topicName := "private-" + fmt.Sprint(time.Now().UnixNano())
	topic := "realtime:" + topicName
	joinPayload := map[string]any{"config": map[string]any{
		"private": true, "broadcast": map[string]any{"self": false, "ack": true},
		"presence": map[string]any{"enabled": true, "key": "private-user"}, "postgres_changes": []any{},
	}}
	join := func(client *websocket.Conn, joinRef string) error {
		if err := send(client, []any{joinRef, joinRef, topic, "phx_join", joinPayload}); err != nil {
			return err
		}
		reply, err := await(ctx, client, "phx_reply")
		if err != nil || reply.Payload["status"] != "ok" {
			return fmt.Errorf("private authorized join: reply=%#v err=%v", reply.Payload, err)
		}
		return nil
	}
	aliceOne, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+aliceToken)
	if err != nil {
		return fmt.Errorf("dial private Alice sender: %w", err)
	}
	defer aliceOne.CloseNow()
	aliceTwo, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+aliceToken)
	if err != nil {
		return fmt.Errorf("dial private Alice receiver: %w", err)
	}
	defer aliceTwo.CloseNow()
	if err = join(aliceOne, "private-one"); err != nil {
		return err
	}
	if err = join(aliceTwo, "private-two"); err != nil {
		return err
	}
	privateBroadcast := map[string]any{"type": "broadcast", "event": "private-ws", "payload": map[string]any{"allowed": true}}
	if err = send(aliceOne, []any{"private-one", "private-broadcast", topic, "broadcast", privateBroadcast}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, aliceOne, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("private broadcast ack: reply=%#v err=%v", reply.Payload, awaitErr)
	}
	if delivery, awaitErr := await(ctx, aliceTwo, "broadcast"); awaitErr != nil || delivery.Payload["event"] != "private-ws" {
		return fmt.Errorf("private broadcast delivery: frame=%#v err=%v", delivery, awaitErr)
	}
	presence := map[string]any{"type": "presence", "event": "TRACK", "payload": map[string]any{"allowed": true}}
	if err = send(aliceOne, []any{"private-one", "private-presence", topic, "presence", presence}); err != nil {
		return err
	}
	if _, awaitErr := await(ctx, aliceTwo, "presence_diff"); awaitErr != nil {
		return fmt.Errorf("private presence delivery: %w", awaitErr)
	}
	if status, raw, requestErr := request(ctx, "POST", httpURL+"/api/broadcast/"+topicName+"/events/private-http?private=true", aliceToken, map[string]any{"allowed": true}, nil); requestErr != nil || status != http.StatusAccepted {
		return fmt.Errorf("private HTTP broadcast status=%d err=%v body=%s", status, requestErr, raw)
	}
	if delivery, awaitErr := awaitUserBroadcast(ctx, aliceTwo); awaitErr != nil || delivery.Event != "private-http" {
		return fmt.Errorf("private HTTP delivery: frame=%#v err=%v", delivery, awaitErr)
	}
	if err = testAnonPrivateChannel(ctx, wsBase, httpURL, tenantSecret); err != nil {
		return err
	}
	readonlyTopic := "realtime:readonly-" + fmt.Sprint(time.Now().UnixNano())
	readonlyBroadcast, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+aliceToken)
	if err != nil {
		return fmt.Errorf("dial private read-only Broadcast: %w", err)
	}
	if err = send(readonlyBroadcast, []any{"readonly-broadcast", "readonly-broadcast", readonlyTopic, "phx_join", joinPayload}); err != nil {
		readonlyBroadcast.CloseNow()
		return err
	}
	if reply, awaitErr := await(ctx, readonlyBroadcast, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		readonlyBroadcast.CloseNow()
		return fmt.Errorf("private read-only Broadcast join: frame=%#v err=%v", reply, awaitErr)
	}
	if err = send(readonlyBroadcast, []any{"readonly-broadcast", "readonly-write", readonlyTopic, "broadcast", privateBroadcast}); err != nil {
		readonlyBroadcast.CloseNow()
		return err
	}
	if err = expectNoEvent(ctx, readonlyBroadcast, "phx_reply", time.Second); err != nil {
		readonlyBroadcast.CloseNow()
		return fmt.Errorf("private denied Broadcast replied despite native noreply contract: %w", err)
	}
	readonlyBroadcast.CloseNow()

	readonlyPresence, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+aliceToken)
	if err != nil {
		return fmt.Errorf("dial private read-only Presence: %w", err)
	}
	defer readonlyPresence.CloseNow()
	if err = send(readonlyPresence, []any{"readonly-presence", "readonly-presence", readonlyTopic, "phx_join", joinPayload}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, readonlyPresence, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("private read-only Presence join: frame=%#v err=%v", reply, awaitErr)
	}
	if err = send(readonlyPresence, []any{"readonly-presence", "readonly-presence-write", readonlyTopic, "presence", presence}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, readonlyPresence, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "error" || fmt.Sprint(reply.Ref) != "readonly-presence-write" {
		return fmt.Errorf("private denied Presence reply: frame=%#v err=%v", reply, awaitErr)
	}
	bob, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+bobToken)
	if err != nil {
		return fmt.Errorf("dial private Bob: %w", err)
	}
	defer bob.CloseNow()
	if err = send(bob, []any{"private-bob", "private-bob", topic, "phx_join", joinPayload}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, bob, "phx_reply"); awaitErr != nil || reply.Payload["status"] == "ok" {
		return fmt.Errorf("private unauthorized join was not rejected: reply=%#v err=%v", reply.Payload, awaitErr)
	}
	if err = send(aliceTwo, []any{"private-two", "private-refresh-revoked", topic, "access_token", map[string]any{"access_token": bobToken}}); err != nil {
		return err
	}
	errorMessage := "You do not have permissions to read from this Channel topic: " + topicName
	if system, awaitErr := await(ctx, aliceTwo, "system"); awaitErr != nil || system.Topic != topic || system.Payload["extension"] != "system" || system.Payload["status"] != "error" || system.Payload["message"] != errorMessage || system.Payload["channel"] != topicName {
		return fmt.Errorf("private refresh did not revoke read access: frame=%#v err=%v", system, awaitErr)
	}
	if closed, awaitErr := await(ctx, aliceTwo, "phx_close"); awaitErr != nil || closed.Topic != topic || fmt.Sprint(closed.JoinRef) != "private-two" {
		return fmt.Errorf("private refresh did not close revoked channel: frame=%#v err=%v", closed, awaitErr)
	}
	headerTopic := "realtime:headers-" + fmt.Sprint(time.Now().UnixNano())
	headerAlice, err := dialHeaders(ctx, wsBase+"?vsn=2.0.0&apikey="+aliceToken, http.Header{"X-E2E-Policy": []string{"allowed"}})
	if err != nil {
		return fmt.Errorf("dial private header-authorized Alice: %w", err)
	}
	defer headerAlice.CloseNow()
	if err = send(headerAlice, []any{"header-allowed", "header-allowed", headerTopic, "phx_join", joinPayload}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, headerAlice, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("private custom-header join: reply=%#v err=%v", reply.Payload, awaitErr)
	}
	noHeaderAlice, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+aliceToken)
	if err != nil {
		return fmt.Errorf("dial private no-header Alice: %w", err)
	}
	defer noHeaderAlice.CloseNow()
	if err = send(noHeaderAlice, []any{"header-denied", "header-denied", headerTopic, "phx_join", joinPayload}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, noHeaderAlice, "phx_reply"); awaitErr != nil || reply.Payload["status"] == "ok" {
		return fmt.Errorf("private missing-header join was not rejected: reply=%#v err=%v", reply.Payload, awaitErr)
	}
	if err = testRevokedPrivateSelect(ctx, wsBase, httpURL, aliceToken, topic, joinPayload, database); err != nil {
		return err
	}
	return nil
}

func testRevokedPrivateSelect(ctx context.Context, wsBase, httpURL, token, topic string, joinPayload map[string]any, database *pgx.Conn) error {
	if _, err := database.Exec(ctx, `REVOKE SELECT ON realtime.messages FROM authenticated`); err != nil {
		return fmt.Errorf("revoke authenticated realtime.messages SELECT: %w", err)
	}
	restored := false
	defer func() {
		if !restored {
			_, _ = database.Exec(context.Background(), `GRANT SELECT ON realtime.messages TO authenticated`)
		}
	}()
	client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("dial revoked private SELECT: %w", err)
	}
	defer client.CloseNow()
	if err = send(client, []any{"revoked-select", "revoked-select", topic, "phx_join", joinPayload}); err != nil {
		return err
	}
	reply, err := await(ctx, client, "phx_reply")
	if err != nil || reply.Payload["status"] == "ok" {
		return fmt.Errorf("revoked private SELECT join was not rejected: frame=%#v err=%v", reply, err)
	}
	topicName := strings.TrimPrefix(topic, "realtime:")
	if status, raw, requestErr := request(ctx, http.MethodPost, httpURL+"/api/broadcast/"+topicName+"/events/revoked-select?private=true", token, map[string]any{"denied": "without-select"}, nil); requestErr != nil || status != http.StatusForbidden || responseMessage(raw) != "Unauthorized" {
		return fmt.Errorf("private write with revoked SELECT status=%d err=%v body=%s", status, requestErr, raw)
	}
	if _, err = database.Exec(ctx, `GRANT SELECT ON realtime.messages TO authenticated`); err != nil {
		return fmt.Errorf("restore authenticated realtime.messages SELECT: %w", err)
	}
	restored = true
	return nil
}

func testAnonPrivateChannel(ctx context.Context, wsBase, httpURL, tenantSecret string) error {
	anonToken := sign(tenantSecret, jwt.MapClaims{"role": "anon", "sub": "anonymous", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	topicName := "anon-" + fmt.Sprint(time.Now().UnixNano())
	topic := "realtime:" + topicName
	joinPayload := map[string]any{"config": map[string]any{
		"private": true, "broadcast": map[string]any{"self": false, "ack": true},
		"presence": map[string]any{"enabled": true, "key": "anonymous"}, "postgres_changes": []any{},
	}}
	connect := func(name string) (*websocket.Conn, error) {
		client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+anonToken)
		if err != nil {
			return nil, fmt.Errorf("dial anon private %s: %w", name, err)
		}
		if err = send(client, []any{name, name, topic, "phx_join", joinPayload}); err != nil {
			client.CloseNow()
			return nil, fmt.Errorf("join anon private %s: %w", name, err)
		}
		reply, err := await(ctx, client, "phx_reply")
		if err != nil || reply.Payload["status"] != "ok" {
			client.CloseNow()
			return nil, fmt.Errorf("join anon private %s: reply=%#v err=%v", name, reply, err)
		}
		return client, nil
	}
	sender, err := connect("anon-sender")
	if err != nil {
		return err
	}
	defer sender.CloseNow()
	receiver, err := connect("anon-receiver")
	if err != nil {
		return err
	}
	defer receiver.CloseNow()

	broadcast := map[string]any{"type": "broadcast", "event": "anon-private-ws", "payload": map[string]any{"allowed": true}}
	if err = send(sender, []any{"anon-sender", "anon-private-broadcast", topic, "broadcast", broadcast}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, sender, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("anon private broadcast ack: frame=%#v err=%v", reply, awaitErr)
	}
	if delivery, awaitErr := await(ctx, receiver, "broadcast"); awaitErr != nil || delivery.Payload["event"] != "anon-private-ws" {
		return fmt.Errorf("anon private broadcast delivery: frame=%#v err=%v", delivery, awaitErr)
	}
	presence := map[string]any{"type": "presence", "event": "TRACK", "payload": map[string]any{"anonymous": true}}
	if err = send(sender, []any{"anon-sender", "anon-private-presence", topic, "presence", presence}); err != nil {
		return err
	}
	if _, awaitErr := await(ctx, receiver, "presence_diff"); awaitErr != nil {
		return fmt.Errorf("anon private presence delivery: %w", awaitErr)
	}
	if status, raw, requestErr := request(ctx, http.MethodPost, httpURL+"/api/broadcast/"+topicName+"/events/anon-private-http?private=true", anonToken, map[string]any{"allowed": true}, nil); requestErr != nil || status != http.StatusAccepted {
		return fmt.Errorf("anon private HTTP broadcast status=%d err=%v body=%s", status, requestErr, raw)
	}
	if delivery, awaitErr := awaitUserBroadcast(ctx, receiver); awaitErr != nil || delivery.Event != "anon-private-http" {
		return fmt.Errorf("anon private HTTP delivery: frame=%#v err=%v", delivery, awaitErr)
	}
	return nil
}

func testCDCValueTypes(ctx context.Context, wsBase, token string, database *pgx.Conn) error {
	c, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("dial CDC value-types client: %w", err)
	}
	defer c.CloseNow()
	topic := "realtime:cdc-value-types"
	join := map[string]any{"config": map[string]any{
		"private":   false,
		"broadcast": map[string]any{"self": false, "ack": false},
		"presence":  map[string]any{"enabled": false},
		"postgres_changes": []any{map[string]any{
			"event": "*", "schema": "public", "table": "e2e_value_types",
		}},
	}}
	if err = send(c, []any{"value-types", "value-types", topic, "phx_join", join}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, c, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("CDC value-types join: frame=%#v err=%v", reply, awaitErr)
	}
	if err = awaitPostgresReady(ctx, c); err != nil {
		return fmt.Errorf("CDC value-types ready: %w", err)
	}
	id := time.Now().UnixNano()
	toastValue := strings.Repeat("unchanged-toast-", 2_000)
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_value_types(
		id,int_value,numeric_value,bool_value,text_value,uid,json_value,bytes_value,ts_value,int_array,nullable_value,
		range_value,enum_value,domain_value,composite_value,matrix_value,toast_value,
		date_value,timestamp_value,time_value,timetz_value,interval_value,
		enum_array,domain_array,composite_array,precise_numeric)
		VALUES($1,42,123.45,true,'héllo','123e4567-e89b-12d3-a456-426614174000',
		'{"nested":{"ok":true},"items":[1,2]}'::jsonb,'\x0001ff'::bytea,
		'2024-01-02 03:04:05+00'::timestamptz,ARRAY[1,2,3]::integer[],NULL,
		'[1,5)'::int4range,'happy'::public.e2e_mood,7::public.e2e_positive,
		ROW(9,'right')::public.e2e_pair,ARRAY[[1,2],[3,4]]::integer[][],$2,
		'2024-01-02'::date,'2024-01-02 03:04:05.123456'::timestamp,
		'03:04:05.123456'::time,'03:04:05+02'::timetz,interval '1 day 02:03:04.5',
		ARRAY['happy','ok']::public.e2e_mood[],ARRAY[7,8]::public.e2e_positive[],
		ARRAY[ROW(9,'right')::public.e2e_pair,ROW(10,'left')::public.e2e_pair],
		123456789012345678901234567890.123456789012345678901234567890)`, id, toastValue); err != nil {
		return err
	}
	delivery, err := await(ctx, c, "postgres_changes")
	if err != nil {
		return fmt.Errorf("CDC value-types delivery: %w", err)
	}
	data, _ := delivery.Payload["data"].(map[string]any)
	record, _ := data["record"].(map[string]any)
	jsonValue, _ := record["json_value"].(map[string]any)
	items, _ := jsonValue["items"].([]any)
	intArray, _ := record["int_array"].([]any)
	matrix, _ := record["matrix_value"].([]any)
	var firstMatrixRow []any
	if len(matrix) > 0 {
		firstMatrixRow, _ = matrix[0].([]any)
	}
	composite, _ := record["composite_value"].(map[string]any)
	enumArray, _ := record["enum_array"].([]any)
	domainArray, _ := record["domain_array"].([]any)
	compositeArray, _ := record["composite_array"].([]any)
	var secondComposite map[string]any
	if len(compositeArray) > 1 {
		secondComposite, _ = compositeArray[1].(map[string]any)
	}
	columnTypes := map[string]string{}
	if columns, ok := data["columns"].([]any); ok {
		for _, raw := range columns {
			if column, ok := raw.(map[string]any); ok {
				columnTypes[fmt.Sprint(column["name"])] = fmt.Sprint(column["type"])
			}
		}
	}
	wantColumnTypes := map[string]string{
		"id": "int8", "int_value": "int4", "numeric_value": "numeric", "bool_value": "bool", "text_value": "text",
		"uid": "uuid", "json_value": "jsonb", "bytes_value": "bytea", "ts_value": "timestamptz", "int_array": "_int4",
		"nullable_value": "text", "range_value": "int4range", "enum_value": "e2e_mood", "domain_value": "e2e_positive",
		"composite_value": "e2e_pair", "matrix_value": "_int4", "toast_value": "text", "date_value": "date",
		"timestamp_value": "timestamp", "time_value": "time", "timetz_value": "timetz", "interval_value": "interval",
		"enum_array": "_e2e_mood", "domain_array": "_e2e_positive", "composite_array": "_e2e_pair",
		"precise_numeric": "numeric",
	}
	if data["type"] != "INSERT" ||
		fmt.Sprint(record["int_value"]) != "42" || fmt.Sprint(record["numeric_value"]) != "123.45" ||
		record["bool_value"] != true || record["text_value"] != "héllo" || record["uid"] != "123e4567-e89b-12d3-a456-426614174000" ||
		len(items) != 2 || record["bytes_value"] != "0001ff" || record["ts_value"] != "2024-01-02T03:04:05+00:00" ||
		len(intArray) != 3 || fmt.Sprint(intArray[2]) != "3" || record["nullable_value"] != nil ||
		record["range_value"] != "[1,5)" || record["enum_value"] != "happy" || fmt.Sprint(record["domain_value"]) != "7" ||
		fmt.Sprint(composite["left_value"]) != "9" || composite["right_value"] != "right" || len(matrix) != 2 || len(firstMatrixRow) != 2 ||
		fmt.Sprint(firstMatrixRow[1]) != "2" || record["toast_value"] != toastValue ||
		record["date_value"] != "2024-01-02" || record["timestamp_value"] != "2024-01-02T03:04:05.123456" ||
		record["time_value"] != "03:04:05.123456" || record["timetz_value"] != "03:04:05+02" ||
		record["interval_value"] != "1 day 02:03:04.5" || len(enumArray) != 2 || enumArray[0] != "happy" || enumArray[1] != "ok" ||
		len(domainArray) != 2 || fmt.Sprint(domainArray[0]) != "7" || fmt.Sprint(domainArray[1]) != "8" ||
		len(compositeArray) != 2 || fmt.Sprint(secondComposite["left_value"]) != "10" || secondComposite["right_value"] != "left" ||
		fmt.Sprint(record["precise_numeric"]) != "123456789012345678901234567890.123456789012345678901234567890" ||
		!reflect.DeepEqual(columnTypes, wantColumnTypes) {
		return fmt.Errorf("CDC value-types contract mismatch: range=%#v enum=%#v domain=%#v composite=%#v matrix=%#v date=%#v timestamp=%#v time=%#v timetz=%#v interval=%#v enum_array=%#v domain_array=%#v composite_array=%#v precise_numeric=%#v toast_len=%d columns=%#v",
			record["range_value"], record["enum_value"], record["domain_value"], record["composite_value"], matrix,
			record["date_value"], record["timestamp_value"], record["time_value"], record["timetz_value"], record["interval_value"],
			record["enum_array"], record["domain_array"], record["composite_array"],
			record["precise_numeric"],
			len(fmt.Sprint(record["toast_value"])), data["columns"])
	}
	if _, err = database.Exec(ctx, `UPDATE public.e2e_value_types SET int_value=43 WHERE id=$1`, id); err != nil {
		return err
	}
	update, err := await(ctx, c, "postgres_changes")
	if err != nil {
		return fmt.Errorf("CDC unchanged-TOAST delivery: %w", err)
	}
	updateData, _ := update.Payload["data"].(map[string]any)
	updateRecord, _ := updateData["record"].(map[string]any)
	if updateData["type"] != "UPDATE" || fmt.Sprint(updateRecord["int_value"]) != "43" || updateRecord["toast_value"] != toastValue {
		return fmt.Errorf("CDC unchanged-TOAST contract mismatch: %#v", updateData)
	}
	return nil
}

func testCDCMaxRecordBytes(ctx context.Context, wsBase, token string, database *pgx.Conn) error {
	c, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("dial CDC max-record client: %w", err)
	}
	defer c.CloseNow()
	topic := "realtime:cdc-max-record"
	join := map[string]any{"config": map[string]any{
		"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false},
		"postgres_changes": []any{map[string]any{"event": "INSERT", "schema": "public", "table": "e2e_large_records"}},
	}}
	if err = send(c, []any{"max-record", "max-record", topic, "phx_join", join}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, c, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("CDC max-record join: frame=%#v err=%v", reply, awaitErr)
	}
	if err = awaitPostgresReady(ctx, c); err != nil {
		return fmt.Errorf("CDC max-record ready: %w", err)
	}
	id := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_large_records(id,small_value,large_value) VALUES($1,'kept',$2)`, id, strings.Repeat("x", 1_100_000)); err != nil {
		return err
	}
	delivery, err := await(ctx, c, "postgres_changes")
	if err != nil {
		return fmt.Errorf("CDC max-record delivery: %w", err)
	}
	data, _ := delivery.Payload["data"].(map[string]any)
	record, _ := data["record"].(map[string]any)
	errors, _ := data["errors"].([]any)
	columns, _ := data["columns"].([]any)
	if data["type"] != "INSERT" || len(columns) != 3 || fmt.Sprint(record["id"]) != fmt.Sprint(id) || record["small_value"] != "kept" {
		return fmt.Errorf("CDC max-record projection mismatch: %#v", data)
	}
	if _, exists := record["large_value"]; exists || len(errors) != 1 || errors[0] != "Error 413: Payload Too Large" {
		return fmt.Errorf("CDC max-record 413 mismatch: %#v", data)
	}
	return nil
}

func testCDCSchemaAndReplicaIdentity(ctx context.Context, wsBase, token string, database *pgx.Conn) error {
	schemaClient, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("dial CDC schema-change client: %w", err)
	}
	defer schemaClient.CloseNow()
	schemaTopic := "realtime:cdc-schema-change"
	schemaJoin := map[string]any{"config": map[string]any{
		"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false},
		"postgres_changes": []any{map[string]any{"event": "INSERT", "schema": "public", "table": "e2e_schema_changes"}},
	}}
	if err = send(schemaClient, []any{"schema", "schema", schemaTopic, "phx_join", schemaJoin}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, schemaClient, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("CDC schema-change join: reply=%#v err=%v", reply.Payload, awaitErr)
	}
	if err = awaitPostgresReady(ctx, schemaClient); err != nil {
		return fmt.Errorf("CDC schema-change ready: %w", err)
	}
	if _, err = database.Exec(ctx, `ALTER TABLE public.e2e_schema_changes ADD COLUMN value text`); err != nil {
		return err
	}
	schemaID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_schema_changes(id,value) VALUES($1,'after-alter')`, schemaID); err != nil {
		return err
	}
	schemaChange, err := await(ctx, schemaClient, "postgres_changes")
	if err != nil {
		return fmt.Errorf("CDC schema-change delivery: %w", err)
	}
	schemaData, _ := schemaChange.Payload["data"].(map[string]any)
	schemaRecord, _ := schemaData["record"].(map[string]any)
	schemaColumns, _ := schemaData["columns"].([]any)
	if schemaData["type"] != "INSERT" || schemaRecord["value"] != "after-alter" || len(schemaColumns) != 2 {
		return fmt.Errorf("CDC schema-change contract mismatch: %#v", schemaData)
	}
	if _, err = database.Exec(ctx, `ALTER PUBLICATION supabase_realtime DROP TABLE public.e2e_schema_changes;
		ALTER TABLE public.e2e_schema_changes DROP COLUMN value;
		ALTER PUBLICATION supabase_realtime ADD TABLE public.e2e_schema_changes`); err != nil {
		return err
	}
	churnID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_schema_changes(id) VALUES($1)`, churnID); err != nil {
		return err
	}
	churnChange, err := await(ctx, schemaClient, "postgres_changes")
	if err != nil {
		return fmt.Errorf("CDC publication-churn delivery: %w", err)
	}
	churnData, _ := churnChange.Payload["data"].(map[string]any)
	churnRecord, _ := churnData["record"].(map[string]any)
	churnColumns, _ := churnData["columns"].([]any)
	if churnData["type"] != "INSERT" || churnRecord["id"] == nil || churnRecord["value"] != nil || len(churnColumns) != 1 {
		return fmt.Errorf("CDC publication-churn contract mismatch: %#v", churnData)
	}

	replicaClient, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("dial CDC replica-identity client: %w", err)
	}
	defer replicaClient.CloseNow()
	replicaTopic := "realtime:cdc-replica-default"
	replicaJoin := map[string]any{"config": map[string]any{
		"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false},
		"postgres_changes": []any{map[string]any{"event": "*", "schema": "public", "table": "e2e_replica_default"}},
	}}
	if err = send(replicaClient, []any{"replica", "replica", replicaTopic, "phx_join", replicaJoin}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, replicaClient, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("CDC replica-identity join: reply=%#v err=%v", reply.Payload, awaitErr)
	}
	if err = awaitPostgresReady(ctx, replicaClient); err != nil {
		return fmt.Errorf("CDC replica-identity ready: %w", err)
	}
	replicaID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_replica_default(id,value) VALUES($1,'delete-me')`, replicaID); err != nil {
		return err
	}
	if inserted, awaitErr := await(ctx, replicaClient, "postgres_changes"); awaitErr != nil {
		return fmt.Errorf("CDC replica-identity insert: %w", awaitErr)
	} else if data, _ := inserted.Payload["data"].(map[string]any); data["type"] != "INSERT" {
		return fmt.Errorf("CDC replica-identity insert mismatch: %#v", inserted.Payload)
	}
	if _, err = database.Exec(ctx, `DELETE FROM public.e2e_replica_default WHERE id=$1`, replicaID); err != nil {
		return err
	}
	deleted, err := await(ctx, replicaClient, "postgres_changes")
	if err != nil {
		return fmt.Errorf("CDC replica-identity delete: %w", err)
	}
	deletedData, _ := deleted.Payload["data"].(map[string]any)
	oldRecord, _ := deletedData["old_record"].(map[string]any)
	if deletedData["type"] != "DELETE" || len(oldRecord) != 1 || oldRecord["id"] == nil || oldRecord["value"] != nil {
		return fmt.Errorf("CDC replica-identity DELETE contract mismatch: %#v", deletedData)
	}

	indexClient, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("dial CDC index-identity client: %w", err)
	}
	defer indexClient.CloseNow()
	indexTopic := "realtime:cdc-replica-index"
	indexJoin := map[string]any{"config": map[string]any{
		"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false},
		"postgres_changes": []any{map[string]any{"event": "*", "schema": "public", "table": "e2e_replica_index"}},
	}}
	if err = send(indexClient, []any{"index", "index", indexTopic, "phx_join", indexJoin}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, indexClient, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("CDC index-identity join: reply=%#v err=%v", reply.Payload, awaitErr)
	}
	if err = awaitPostgresReady(ctx, indexClient); err != nil {
		return fmt.Errorf("CDC index-identity ready: %w", err)
	}
	indexID := time.Now().UnixNano()
	identityValue := fmt.Sprintf("identity-%d", indexID)
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_replica_index(id,identity_value,payload) VALUES($1,$2,'hidden-on-delete')`, indexID, identityValue); err != nil {
		return err
	}
	if _, awaitErr := await(ctx, indexClient, "postgres_changes"); awaitErr != nil {
		return fmt.Errorf("CDC index-identity insert: %w", awaitErr)
	}
	if _, err = database.Exec(ctx, `DELETE FROM public.e2e_replica_index WHERE id=$1`, indexID); err != nil {
		return err
	}
	indexDeleted, err := await(ctx, indexClient, "postgres_changes")
	if err != nil {
		return fmt.Errorf("CDC index-identity delete: %w", err)
	}
	indexDeletedData, _ := indexDeleted.Payload["data"].(map[string]any)
	indexOldRecord, _ := indexDeletedData["old_record"].(map[string]any)
	if indexDeletedData["type"] != "DELETE" || len(indexOldRecord) != 1 || indexOldRecord["identity_value"] != identityValue || indexOldRecord["id"] != nil || indexOldRecord["payload"] != nil {
		return fmt.Errorf("CDC index replica-identity DELETE contract mismatch: %#v", indexDeletedData)
	}
	return nil
}

func sendClientUserBroadcast(ctx context.Context, c *websocket.Conn, joinRef, ref, topic, event string, encoding byte, metadata, payload []byte) error {
	for name, size := range map[string]int{"join_ref": len(joinRef), "ref": len(ref), "topic": len(topic), "event": len(event), "metadata": len(metadata)} {
		if size > 255 {
			return fmt.Errorf("client binary %s exceeds one-byte length", name)
		}
	}
	raw := []byte{3, byte(len(joinRef)), byte(len(ref)), byte(len(topic)), byte(len(event)), byte(len(metadata)), encoding}
	raw = append(raw, joinRef...)
	raw = append(raw, ref...)
	raw = append(raw, topic...)
	raw = append(raw, event...)
	raw = append(raw, metadata...)
	raw = append(raw, payload...)
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return c.Write(writeCtx, websocket.MessageBinary, raw)
}

func sendClientBinaryPush(ctx context.Context, c *websocket.Conn, joinRef, ref, topic, event string, payload []byte) error {
	for name, size := range map[string]int{"join_ref": len(joinRef), "ref": len(ref), "topic": len(topic), "event": len(event)} {
		if size > 255 {
			return fmt.Errorf("client type-0 binary %s exceeds one-byte length", name)
		}
	}
	raw := []byte{0, byte(len(joinRef)), byte(len(ref)), byte(len(topic)), byte(len(event))}
	raw = append(raw, joinRef...)
	raw = append(raw, ref...)
	raw = append(raw, topic...)
	raw = append(raw, event...)
	raw = append(raw, payload...)
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return c.Write(writeCtx, websocket.MessageBinary, raw)
}

func awaitBinaryBroadcast(parent context.Context, c *websocket.Conn) (string, string, []byte, error) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	for {
		typ, raw, err := c.Read(ctx)
		if err != nil {
			return "", "", nil, err
		}
		if typ != websocket.MessageBinary || len(raw) < 3 || raw[0] != 2 {
			continue
		}
		topicLen, eventLen := int(raw[1]), int(raw[2])
		offset := 3
		if offset+topicLen+eventLen > len(raw) {
			return "", "", nil, fmt.Errorf("truncated type-2 binary broadcast")
		}
		topic := string(raw[offset : offset+topicLen])
		offset += topicLen
		event := string(raw[offset : offset+eventLen])
		offset += eventLen
		return topic, event, append([]byte(nil), raw[offset:]...), nil
	}
}

func testJWKSSelection(ctx context.Context, base, wsBase, adminToken, socketToken, tenantSecret string) error {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("generate JWKS test key: %w", err)
	}
	edPublic, edPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return fmt.Errorf("generate Ed25519 JWKS test key: %w", err)
	}
	ec256, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return fmt.Errorf("generate ES256 JWKS test key: %w", err)
	}
	ec384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		return fmt.Errorf("generate ES384 JWKS test key: %w", err)
	}
	ec512, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	if err != nil {
		return fmt.Errorf("generate ES512 JWKS test key: %w", err)
	}
	ecJWK := func(kid, curve string, key *ecdsa.PrivateKey) map[string]any {
		coordinateSize := (key.Curve.Params().BitSize + 7) / 8
		coordinate := func(value *big.Int) string {
			raw := value.Bytes()
			padded := make([]byte, coordinateSize)
			copy(padded[len(padded)-len(raw):], raw)
			return base64.RawURLEncoding.EncodeToString(padded)
		}
		return map[string]any{"kty": "EC", "kid": kid, "crv": curve, "x": coordinate(key.X), "y": coordinate(key.Y)}
	}
	octSecret := []byte("e2e-exact-oct-jwk-secret")
	jwks := map[string]any{"keys": []any{
		map[string]any{
			"kty": "RSA", "kid": "e2e-rsa",
			"n": base64.RawURLEncoding.EncodeToString(privateKey.PublicKey.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(privateKey.PublicKey.E)).Bytes()),
		},
		map[string]any{
			"kty": "oct", "kid": "e2e-oct", "alg": "HS256",
			"k": base64.RawURLEncoding.EncodeToString(octSecret),
		},
		map[string]any{
			"kty": "OKP", "crv": "Ed25519", "kid": "e2e-ed25519",
			"x": base64.RawURLEncoding.EncodeToString(edPublic),
		},
		map[string]any{
			"kty": "OKP", "crv": "Ed448", "kid": "interop",
			"x": "4HWKMyZ5OaOU-1zLIC7oUc68LonJGsEoniv83f2f-fxWlLD1adf36doW4c3pMBsp9IEos8vRFoWA",
		},
		ecJWK("e2e-es256", "P-256", ec256),
		ecJWK("e2e-es384", "P-384", ec384),
		ecJWK("e2e-es512", "P-521", ec512),
	}}
	update := map[string]any{"tenant": map[string]any{"external_id": "tenant-one", "jwt_jwks": jwks}}
	if status, raw, requestErr := request(ctx, http.MethodPost, base+"/api/tenants", adminToken, update, nil); requestErr != nil || status != http.StatusOK {
		return fmt.Errorf("configure tenant JWKS: status=%d body=%s err=%v", status, raw, requestErr)
	}
	claims := jwt.MapClaims{"role": "authenticated", "sub": "jwks-e2e", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()}
	signed := func(method jwt.SigningMethod, key any, kid string) (string, error) {
		token := jwt.NewWithClaims(method, claims)
		token.Header["kid"] = kid
		return token.SignedString(key)
	}
	edSigned := func(kid string) (string, error) {
		header, marshalErr := json.Marshal(map[string]any{"alg": "Ed25519", "kid": kid, "typ": "JWT"})
		if marshalErr != nil {
			return "", marshalErr
		}
		payload, marshalErr := json.Marshal(claims)
		if marshalErr != nil {
			return "", marshalErr
		}
		signingInput := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
		signature := ed25519.Sign(edPrivate, []byte(signingInput))
		return signingInput + "." + base64.RawURLEncoding.EncodeToString(signature), nil
	}
	join := func(name, accessToken, wantReason string) error {
		c, dialErr := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+socketToken)
		if dialErr != nil {
			return fmt.Errorf("JWKS %s dial: %w", name, dialErr)
		}
		defer c.CloseNow()
		topic := "realtime:jwks-" + name
		payload := map[string]any{"access_token": accessToken, "config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{}}}
		if sendErr := send(c, []any{name, name, topic, "phx_join", payload}); sendErr != nil {
			return sendErr
		}
		reply, awaitErr := await(ctx, c, "phx_reply")
		if awaitErr != nil {
			return fmt.Errorf("JWKS %s join: %w", name, awaitErr)
		}
		if wantReason == "" {
			if reply.Payload["status"] != "ok" {
				return fmt.Errorf("JWKS %s valid token rejected: %#v", name, reply.Payload)
			}
			return nil
		}
		response, _ := reply.Payload["response"].(map[string]any)
		if reply.Payload["status"] != "error" || response["reason"] != wantReason {
			return fmt.Errorf("JWKS %s rejection mismatch: got=%#v want=%q", name, reply.Payload, wantReason)
		}
		return nil
	}
	rsaOK, err := signed(jwt.SigningMethodRS256, privateKey, "e2e-rsa")
	if err != nil {
		return err
	}
	if err = join("rsa-valid", rsaOK, ""); err != nil {
		return err
	}
	for _, test := range []struct {
		name string
		kid  string
		key  any
		alg  jwt.SigningMethod
	}{
		{name: "rs384-valid", kid: "e2e-rsa", key: privateKey, alg: jwt.SigningMethodRS384},
		{name: "rs512-valid", kid: "e2e-rsa", key: privateKey, alg: jwt.SigningMethodRS512},
		{name: "es256-valid", kid: "e2e-es256", key: ec256, alg: jwt.SigningMethodES256},
		{name: "es384-valid", kid: "e2e-es384", key: ec384, alg: jwt.SigningMethodES384},
		{name: "es512-valid", kid: "e2e-es512", key: ec512, alg: jwt.SigningMethodES512},
	} {
		algorithmToken, signErr := signed(test.alg, test.key, test.kid)
		if signErr != nil {
			return fmt.Errorf("%s signing: %w", test.name, signErr)
		}
		if err = join(test.name, algorithmToken, ""); err != nil {
			return err
		}
	}
	rsaWrongKid, err := signed(jwt.SigningMethodRS256, privateKey, "other-rsa")
	if err != nil {
		return err
	}
	if err = join("rsa-wrong-kid", rsaWrongKid, "JwtSignerError: Failed to generate JWT signer, check your JWT secret or JWKS configuration"); err != nil {
		return err
	}
	edOK, err := edSigned("e2e-ed25519")
	if err != nil {
		return err
	}
	if err = join("ed25519-valid", edOK, ""); err != nil {
		return err
	}
	edWrongKid, err := edSigned("other-ed25519")
	if err != nil {
		return err
	}
	if err = join("ed25519-wrong-kid", edWrongKid, "JwtSignerError: Failed to generate JWT signer, check your JWT secret or JWKS configuration"); err != nil {
		return err
	}
	ed448RFC8032 := "eyJhbGciOiJFZDQ0OCIsImtpZCI6ImludGVyb3AiLCJ0eXAiOiJKV1QifQ.eyJyb2xlIjoiYXV0aGVudGljYXRlZCIsImlhdCI6MTcwMDAwMDAwMCwiZXhwIjo0MTAyNDQ0ODAwfQ.kbZokQVhlLv9COLXnMZNqEM_BmgcsSrw4K1un6g7C62ZlxuDaBjQRuU4aYq3UqDRGgfHemXxFXqAvNr6Eny--12D_ey8Q9_3VszvIrJikJV4oi-UrjbymmW_F6QjVIr10Vk8Dq4Ig3QgqKKTnI4hFAkA"
	if err = join("ed448-runtime-unavailable", ed448RFC8032, "JwtSignatureError: Failed to validate JWT signature"); err != nil {
		return err
	}
	octOK, err := signed(jwt.SigningMethodHS256, octSecret, "e2e-oct")
	if err != nil {
		return err
	}
	if err = join("oct-valid", octOK, ""); err != nil {
		return err
	}
	octCollision, err := signed(jwt.SigningMethodHS256, []byte(tenantSecret), "e2e-oct")
	if err != nil {
		return err
	}
	if err = join("oct-collision", octCollision, "JwtSignatureError: Failed to validate JWT signature"); err != nil {
		return err
	}
	hsFallback, err := signed(jwt.SigningMethodHS256, []byte(tenantSecret), "missing-oct")
	if err != nil {
		return err
	}
	if err = join("hs-fallback", hsFallback, ""); err != nil {
		return err
	}
	for _, test := range []struct {
		name string
		alg  jwt.SigningMethod
	}{
		{name: "hs384-fallback", alg: jwt.SigningMethodHS384},
		{name: "hs512-fallback", alg: jwt.SigningMethodHS512},
	} {
		algorithmToken, signErr := signed(test.alg, []byte(tenantSecret), "missing-"+test.name)
		if signErr != nil {
			return fmt.Errorf("%s signing: %w", test.name, signErr)
		}
		if err = join(test.name, algorithmToken, ""); err != nil {
			return err
		}
	}
	psUnsupported, err := signed(jwt.SigningMethodPS256, privateKey, "e2e-rsa")
	if err != nil {
		return err
	}
	return join("ps-unsupported", psUnsupported, "JwtSignerError: Failed to generate JWT signer, check your JWT secret or JWKS configuration")
}

func testProtocolErrors(ctx context.Context, wsBase, apiKey, tenantSecret string) error {
	c, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+apiKey)
	if err != nil {
		return fmt.Errorf("protocol error dial: %w", err)
	}
	defer c.CloseNow()
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = c.Write(writeCtx, websocket.MessageText, []byte("not json"))
	cancel()
	if err != nil {
		return fmt.Errorf("malformed frame write: %w", err)
	}
	if err = send(c, []any{nil, "after-malformed", "phoenix", "heartbeat", map[string]any{}}); err != nil {
		return err
	}
	if reply, err := await(ctx, c, "phx_reply"); err != nil || fmt.Sprint(reply.Ref) != "after-malformed" {
		return fmt.Errorf("connection did not survive malformed frame: reply=%#v err=%v", reply, err)
	}
	if err = testMalformedBinaryFrames(ctx, c); err != nil {
		return err
	}
	joinError := func(ref, topic string, payload any, want string) error {
		jc, dialErr := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+apiKey)
		if dialErr != nil {
			return dialErr
		}
		defer jc.CloseNow()
		if err := send(jc, []any{ref, ref, topic, "phx_join", payload}); err != nil {
			return err
		}
		reply, err := await(ctx, jc, "phx_reply")
		if err != nil {
			return err
		}
		response, _ := reply.Payload["response"].(map[string]any)
		if reply.Payload["status"] != "error" || response["reason"] != want {
			return fmt.Errorf("join error ref=%s got=%#v want=%q", ref, reply.Payload, want)
		}
		return nil
	}
	if err := joinError("err-topic", "realtime:", map[string]any{}, "TopicNameRequired: You must provide a topic name"); err != nil {
		return err
	}
	missingRole := sign(tenantSecret, jwt.MapClaims{"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	if err := joinError("err-claims", "realtime:error-claims", map[string]any{"access_token": missingRole}, "InvalidJWTToken: Fields `role` and `exp` are required in JWT"); err != nil {
		return err
	}
	if err := joinError("err-malformed-jwt", "realtime:error-malformed-jwt", map[string]any{"access_token": "not-a-jwt"}, "MalformedJWT: The token provided is not a valid JWT"); err != nil {
		return err
	}
	badSignature := sign("wrong-tenant-secret", jwt.MapClaims{"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "role": "authenticated"})
	if err := joinError("err-jwt-signature", "realtime:error-jwt-signature", map[string]any{"access_token": badSignature}, "JwtSignatureError: Failed to validate JWT signature"); err != nil {
		return err
	}
	expired := sign(tenantSecret, jwt.MapClaims{"iat": time.Now().Add(-time.Minute).Unix(), "exp": time.Now().Add(-5 * time.Second).Unix(), "role": "authenticated"})
	expiredConn, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+apiKey)
	if err != nil {
		return err
	}
	defer expiredConn.CloseNow()
	if err = send(expiredConn, []any{"err-expired-jwt", "err-expired-jwt", "realtime:error-expired-jwt", "phx_join", map[string]any{"access_token": expired}}); err != nil {
		return err
	}
	expiredReply, err := await(ctx, expiredConn, "phx_reply")
	response, _ := expiredReply.Payload["response"].(map[string]any)
	reason, _ := response["reason"].(string)
	if err != nil || expiredReply.Payload["status"] != "error" || !regexp.MustCompile(`^InvalidJWTToken: Token has expired [0-9]+ seconds ago$`).MatchString(reason) {
		return fmt.Errorf("expired JWT error mismatch: reply=%#v err=%v", expiredReply.Payload, err)
	}
	replaySince := time.Now().Add(-time.Minute).UnixMilli()
	publicReplay := map[string]any{"config": map[string]any{"broadcast": map[string]any{"replay": map[string]any{"since": replaySince, "limit": 2}}}}
	if err := joinError("err-public-replay", "realtime:error-replay", publicReplay, "UnableToReplayMessages: Replay is not allowed for public channels"); err != nil {
		return err
	}
	invalidReplay := map[string]any{"config": map[string]any{"private": true, "broadcast": map[string]any{"replay": map[string]any{"since": replaySince, "limit": "bad"}}}}
	if err := joinError("err-invalid-replay", "realtime:error-invalid-replay", invalidReplay, "UnableToReplayMessages: Replay params are not valid"); err != nil {
		return err
	}
	if err := testInvalidRefresh(ctx, wsBase, apiKey, tenantSecret); err != nil {
		return err
	}
	if err := testTokenExpiry(ctx, wsBase, apiKey, tenantSecret); err != nil {
		return err
	}
	if err := testDuplicateJoin(ctx, wsBase, apiKey); err != nil {
		return err
	}
	if err := testLeaveLifecycle(ctx, wsBase, apiKey); err != nil {
		return err
	}
	return nil
}

func testMalformedBinaryFrames(ctx context.Context, c *websocket.Conn) error {
	// Native rescues serializer failures and leaves the transport usable. Cover
	// every truncated type-0/type-3 header boundary, field overruns, every
	// server-only/unknown frame type, and invalid JSON metadata.
	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "empty", raw: []byte{}},
		{name: "push-type-only", raw: []byte{0}},
		{name: "push-one-length", raw: []byte{0, 0}},
		{name: "push-two-lengths", raw: []byte{0, 0, 0}},
		{name: "push-three-lengths", raw: []byte{0, 0, 0, 0}},
		{name: "push-join-ref-overrun", raw: []byte{0, 1, 0, 0, 0}},
		{name: "push-ref-overrun", raw: []byte{0, 0, 1, 0, 0}},
		{name: "push-topic-overrun", raw: []byte{0, 0, 0, 1, 0}},
		{name: "push-event-overrun", raw: []byte{0, 0, 0, 0, 1}},
		{name: "reply-server-only", raw: []byte{1}},
		{name: "broadcast-server-only", raw: []byte{2}},
		{name: "user-push-type-only", raw: []byte{3}},
		{name: "user-push-one-length", raw: []byte{3, 0}},
		{name: "user-push-two-lengths", raw: []byte{3, 0, 0}},
		{name: "user-push-three-lengths", raw: []byte{3, 0, 0, 0}},
		{name: "user-push-four-lengths", raw: []byte{3, 0, 0, 0, 0}},
		{name: "user-push-missing-encoding", raw: []byte{3, 0, 0, 0, 0, 0}},
		{name: "user-push-join-ref-overrun", raw: []byte{3, 1, 0, 0, 0, 0, 0}},
		{name: "user-push-ref-overrun", raw: []byte{3, 0, 1, 0, 0, 0, 0}},
		{name: "user-push-topic-overrun", raw: []byte{3, 0, 0, 1, 0, 0, 0}},
		{name: "user-push-event-overrun", raw: []byte{3, 0, 0, 0, 1, 0, 0}},
		{name: "user-push-metadata-overrun", raw: []byte{3, 0, 0, 0, 0, 1, 0}},
		{name: "user-push-invalid-metadata", raw: []byte{3, 0, 0, 0, 0, 1, 0, '{'}},
		{name: "user-broadcast-server-only", raw: []byte{4}},
		{name: "unknown-type", raw: []byte{255}},
	}
	for _, test := range cases {
		writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := c.Write(writeCtx, websocket.MessageBinary, test.raw)
		cancel()
		if err != nil {
			return fmt.Errorf("malformed binary frame %s write: %w", test.name, err)
		}
		ref := "after-malformed-binary-" + test.name
		if err = send(c, []any{nil, ref, "phoenix", "heartbeat", map[string]any{}}); err != nil {
			return err
		}
		reply, awaitErr := await(ctx, c, "phx_reply")
		if awaitErr != nil || fmt.Sprint(reply.Ref) != ref {
			return fmt.Errorf("connection did not survive malformed binary frame %s: reply=%#v err=%v", test.name, reply, awaitErr)
		}
	}
	return nil
}

func testTokenExpiry(ctx context.Context, wsBase, apiKey, tenantSecret string) error {
	c, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+apiKey)
	if err != nil {
		return fmt.Errorf("token expiry dial: %w", err)
	}
	defer c.CloseNow()
	topic := "realtime:token-expiry-v2"
	short := sign(tenantSecret, jwt.MapClaims{"iat": time.Now().Unix(), "exp": time.Now().Add(2 * time.Second).Unix(), "role": "authenticated"})
	join := map[string]any{"config": map[string]any{"broadcast": map[string]any{"self": false, "ack": true}}, "access_token": short}
	if err = send(c, []any{"expiry-v2", "expiry-v2", topic, "phx_join", join}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, c, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("token expiry setup join: frame=%#v err=%v", reply, awaitErr)
	}
	if system, awaitErr := await(ctx, c, "system"); awaitErr != nil || system.Topic != topic || system.Payload["extension"] != "system" || system.Payload["status"] != "error" || !strings.Contains(fmt.Sprint(system.Payload["message"]), "Token has expired") {
		return fmt.Errorf("token expiry system mismatch: frame=%#v err=%v", system, awaitErr)
	}
	if closed, awaitErr := await(ctx, c, "phx_close"); awaitErr != nil || closed.Topic != topic {
		return fmt.Errorf("expired token did not close channel: frame=%#v err=%v", closed, awaitErr)
	}
	return nil
}

func testLeaveLifecycle(ctx context.Context, wsBase, apiKey string) error {
	c, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+apiKey)
	if err != nil {
		return fmt.Errorf("leave lifecycle dial: %w", err)
	}
	defer c.CloseNow()
	topic := "realtime:leave-lifecycle"
	if err = send(c, []any{"leave-join", "leave-join", topic, "phx_join", map[string]any{}}); err != nil {
		return err
	}
	if reply, e := await(ctx, c, "phx_reply"); e != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("leave lifecycle join: frame=%#v err=%v", reply, e)
	}
	if err = send(c, []any{"leave-join", "leave-ref", topic, "phx_leave", map[string]any{}}); err != nil {
		return err
	}
	seenReply, seenClose := false, false
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for !seenReply || !seenClose {
		f, e := readFrame(readCtx, c, 10*time.Second)
		if e != nil {
			return fmt.Errorf("leave lifecycle reply=%t close=%t: %w", seenReply, seenClose, e)
		}
		if f.Topic != topic {
			continue
		}
		if f.Event == "phx_reply" && fmt.Sprint(f.Ref) == "leave-ref" && f.Payload["status"] == "ok" {
			seenReply = true
		}
		if f.Event == "phx_close" && fmt.Sprint(f.JoinRef) == "leave-join" {
			seenClose = true
		}
	}
	return nil
}

func testDuplicateJoin(ctx context.Context, wsBase, apiKey string) error {
	c, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+apiKey)
	if err != nil {
		return fmt.Errorf("duplicate join dial: %w", err)
	}
	defer c.CloseNow()
	topic := "realtime:duplicate-join"
	join := map[string]any{"config": map[string]any{"broadcast": map[string]any{"self": false, "ack": true}}}
	if err = send(c, []any{"duplicate-old", "duplicate-old", topic, "phx_join", join}); err != nil {
		return err
	}
	if reply, e := await(ctx, c, "phx_reply"); e != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("duplicate initial join: frame=%#v err=%v", reply, e)
	}
	if err = send(c, []any{"duplicate-new", "duplicate-new", topic, "phx_join", join}); err != nil {
		return err
	}
	seenClose, seenJoin := false, false
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for !seenClose || !seenJoin {
		f, e := readFrame(readCtx, c, 10*time.Second)
		if e != nil {
			return fmt.Errorf("duplicate join lifecycle close=%t join=%t: %w", seenClose, seenJoin, e)
		}
		switch f.Event {
		case "phx_close":
			if f.Topic == topic && fmt.Sprint(f.JoinRef) == "duplicate-old" {
				seenClose = true
			}
		case "phx_reply":
			if f.Topic == topic && fmt.Sprint(f.JoinRef) == "duplicate-new" && f.Payload["status"] == "ok" {
				seenJoin = true
			}
		}
	}
	return nil
}

func testInvalidRefresh(ctx context.Context, wsBase, apiKey, tenantSecret string) error {
	c, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+apiKey)
	if err != nil {
		return fmt.Errorf("refresh error dial: %w", err)
	}
	defer c.CloseNow()
	join := map[string]any{"config": map[string]any{"broadcast": map[string]any{"self": false, "ack": true}}}
	for _, topic := range []string{"realtime:refresh-a", "realtime:refresh-b"} {
		if err = send(c, []any{topic, topic, topic, "phx_join", join}); err != nil {
			return err
		}
		reply, e := await(ctx, c, "phx_reply")
		if e != nil || reply.Topic != topic || reply.Payload["status"] != "ok" {
			return fmt.Errorf("refresh setup join topic=%s reply=%#v err=%v", topic, reply, e)
		}
	}
	validRefresh := sign(tenantSecret, jwt.MapClaims{"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "role": "authenticated", "sub": "refresh-user"})
	if err = send(c, []any{"realtime:refresh-b", "refresh-valid", "realtime:refresh-b", "access_token", map[string]any{"access_token": validRefresh}}); err != nil {
		return err
	}
	missingRole := sign(tenantSecret, jwt.MapClaims{"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	if err = send(c, []any{"realtime:refresh-a", "refresh-invalid", "realtime:refresh-a", "access_token", map[string]any{"access_token": missingRole}}); err != nil {
		return err
	}
	system, err := await(ctx, c, "system")
	if err != nil || system.Topic != "realtime:refresh-a" || system.Payload["extension"] != "system" || system.Payload["status"] != "error" || system.Payload["message"] != "Fields `role` and `exp` are required in JWT" || system.Payload["channel"] != "refresh-a" {
		return fmt.Errorf("invalid refresh system mismatch: frame=%#v err=%v", system, err)
	}
	closed, err := await(ctx, c, "phx_close")
	if err != nil || closed.Topic != "realtime:refresh-a" {
		return fmt.Errorf("invalid refresh did not close only its channel: frame=%#v err=%v", closed, err)
	}
	if err = send(c, []any{"realtime:refresh-b", "refresh-b-live", "realtime:refresh-b", "broadcast", map[string]any{"type": "broadcast", "event": "still-live", "payload": map[string]any{"ok": true}}}); err != nil {
		return err
	}
	reply, err := await(ctx, c, "phx_reply")
	if err != nil || reply.Topic != "realtime:refresh-b" || fmt.Sprint(reply.Ref) != "refresh-b-live" || reply.Payload["status"] != "ok" {
		return fmt.Errorf("invalid refresh closed sibling channel/socket: frame=%#v err=%v", reply, err)
	}
	return nil
}

func testOperationalPages(ctx context.Context, base string) error {
	for _, check := range []struct {
		path string
		want string
	}{{"/", "Supabase Realtime: Multiplayer Edition"}, {"/status", "Cluster Status"}, {"/inspector", "Realtime Inspector"}, {"/inspector/new", "Realtime Inspector"}} {
		status, raw, err := request(ctx, "GET", base+check.path, "", nil, nil)
		if err != nil || status != http.StatusOK || !bytes.Contains(raw, []byte(check.want)) {
			return fmt.Errorf("operations page %s status=%d err=%v body=%s", check.path, status, err, raw)
		}
	}
	user, password := env("DASHBOARD_USER", "test_user"), env("DASHBOARD_PASSWORD", "test_password")
	if status, _, err := requestBasic(ctx, "GET", base+"/admin/tenants", "", "", "", nil); err != nil || status != http.StatusUnauthorized {
		return fmt.Errorf("dashboard unauthorized status=%d err=%v", status, err)
	}
	for _, check := range []struct {
		path string
		want string
	}{{"/admin/tenants", "tenant-one"}, {"/admin/feature-flags", "Feature Flags"}, {"/admin/dashboard/sql_inspector", "SQL Inspector"}, {"/admin/dashboard/node_info", "Node Info"}, {"/admin/dashboard/tenant_info", "Tenant Info"}, {"/admin/dashboard/tenant_migrations", "Tenant Migrations"}, {"/admin/dashboard/route_name", "Process Dump"}} {
		status, raw, err := requestBasic(ctx, "GET", base+check.path, user, password, "", nil)
		if err != nil || status != http.StatusOK || !bytes.Contains(raw, []byte(check.want)) {
			return fmt.Errorf("dashboard page %s status=%d err=%v body=%s", check.path, status, err, raw)
		}
	}
	status, raw, location, err := requestBasicResponse(ctx, "GET", base+"/admin/dashboard", user, password, "", nil)
	if err != nil || status != http.StatusFound || location != "/admin/dashboard/home" {
		return fmt.Errorf("dashboard redirect status=%d location=%q err=%v body=%s", status, location, err, raw)
	}
	status, raw, err = requestBasic(ctx, "GET", base+location, user, password, "", nil)
	if err != nil || status != http.StatusOK || !bytes.Contains(raw, []byte("Dashboard")) {
		return fmt.Errorf("dashboard home status=%d err=%v body=%s", status, err, raw)
	}
	if env("TEST_GO_OPERATIONS_MUTATION", "false") == "true" {
		if err = testGoFeatureFlagOperations(ctx, base, user, password); err != nil {
			return err
		}
		if err = testGoSQLInspector(ctx, base, user, password); err != nil {
			return err
		}
		return testGoDiagnosticPages(ctx, base, user, password)
	}
	return nil
}

func testGoDiagnosticPages(ctx context.Context, base, user, password string) error {
	checks := []struct {
		path string
		want []string
	}{
		{path: "/admin/dashboard/tenant_info?external_id=tenant-one", want: []string{"Tenant Info", "tenant-one", "db_pass_realtime", "***", "migrations ready:</strong> true"}},
		{path: "/admin/dashboard/tenant_migrations?external_id=tenant-one", want: []string{"Tenant Migrations", "Control-plane count:</strong>", "Schema ready:</strong> true"}},
		{path: "/admin/dashboard/node_info", want: []string{"Node Info", "local", "true", "Master Region", "primary", "Read Replica", "postgres"}},
		{path: "/admin/dashboard/route_name", want: []string{"Process Dump", "goroutine profile"}},
	}
	for _, check := range checks {
		status, raw, err := requestBasic(ctx, http.MethodGet, base+check.path, user, password, "", nil)
		if err != nil || status != http.StatusOK {
			return fmt.Errorf("diagnostic page %s status=%d err=%v", check.path, status, err)
		}
		for _, marker := range check.want {
			if !bytes.Contains(raw, []byte(marker)) {
				return fmt.Errorf("diagnostic page %s is missing %q: %s", check.path, marker, raw)
			}
		}
	}
	return nil
}

func testGoSQLInspector(ctx context.Context, base, user, password string) error {
	path := base + "/admin/dashboard/sql_inspector"
	status, raw, err := requestBasic(ctx, http.MethodGet, path, user, password, "", nil)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("SQL Inspector initial page status=%d err=%v", status, err)
	}
	csrfPattern := regexp.MustCompile(`name="csrf" value="([^"]+)"`)
	match := csrfPattern.FindSubmatch(raw)
	if len(match) != 2 {
		return fmt.Errorf("SQL Inspector page has no CSRF token")
	}
	if status, _, err = requestBasic(ctx, http.MethodPost, path, user, password, "application/x-www-form-urlencoded", []byte("sql=SELECT+1")); err != nil || status != http.StatusForbidden {
		return fmt.Errorf("SQL Inspector CSRF rejection status=%d err=%v", status, err)
	}
	form := url.Values{
		"csrf": {string(match[1])},
		"sql":  {`SELECT external_id,jwt_secret,max_events_per_second FROM _realtime.tenants WHERE external_id='tenant-one'`},
	}
	status, raw, err = requestBasic(ctx, http.MethodPost, path, user, password, "application/x-www-form-urlencoded", []byte(form.Encode()))
	if err != nil || status != http.StatusOK || !bytes.Contains(raw, []byte("tenant-one")) || !bytes.Contains(raw, []byte("***")) {
		return fmt.Errorf("SQL Inspector read/masking status=%d err=%v body=%s", status, err, raw)
	}
	form.Set("sql", `DELETE FROM _realtime.tenants WHERE false`)
	status, raw, err = requestBasic(ctx, http.MethodPost, path, user, password, "application/x-www-form-urlencoded", []byte(form.Encode()))
	if err != nil || status != http.StatusOK || !bytes.Contains(raw, []byte("Only SELECT queries are allowed")) {
		return fmt.Errorf("SQL Inspector write rejection status=%d err=%v body=%s", status, err, raw)
	}
	form.Set("sql", `WITH changed AS (UPDATE _realtime.tenants SET name='must-not-change' WHERE false RETURNING name) SELECT * FROM changed`)
	status, raw, err = requestBasic(ctx, http.MethodPost, path, user, password, "application/x-www-form-urlencoded", []byte(form.Encode()))
	if err != nil || status != http.StatusOK || !bytes.Contains(raw, []byte("Error:")) {
		return fmt.Errorf("SQL Inspector read-only transaction rejection status=%d err=%v body=%s", status, err, raw)
	}
	return nil
}

func testGoFeatureFlagOperations(ctx context.Context, base, user, password string) error {
	status, raw, err := requestBasic(ctx, "GET", base+"/admin/feature-flags", user, password, "", nil)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("feature flags initial page status=%d err=%v", status, err)
	}
	csrfPattern := regexp.MustCompile(`name="csrf" value="([^"]+)"`)
	match := csrfPattern.FindSubmatch(raw)
	if len(match) != 2 {
		return fmt.Errorf("feature flags page has no CSRF token")
	}
	csrf := string(match[1])
	if status, _, err = requestBasic(ctx, "POST", base+"/admin/feature-flags", user, password, "application/x-www-form-urlencoded", []byte("action=create&name=must-not-pass")); err != nil || status != http.StatusForbidden {
		return fmt.Errorf("feature flag CSRF rejection status=%d err=%v", status, err)
	}
	name := fmt.Sprintf("e2e_flag_%d", time.Now().UnixNano())
	if status, _, err = requestBasic(ctx, "POST", base+"/admin/feature-flags", user, password, "application/x-www-form-urlencoded", []byte(url.Values{"csrf": {csrf}, "action": {"create"}, "name": {name}}.Encode())); err != nil || status != http.StatusSeeOther {
		return fmt.Errorf("feature flag create status=%d err=%v", status, err)
	}
	status, raw, err = requestBasic(ctx, "GET", base+"/admin/feature-flags", user, password, "", nil)
	if err != nil || status != http.StatusOK || !bytes.Contains(raw, []byte(name)) {
		return fmt.Errorf("feature flag persistence status=%d err=%v", status, err)
	}
	if status, _, err = requestBasic(ctx, "POST", base+"/admin/feature-flags", user, password, "application/x-www-form-urlencoded", []byte(url.Values{"csrf": {csrf}, "action": {"toggle"}, "name": {name}, "enabled": {"true"}}.Encode())); err != nil || status != http.StatusSeeOther {
		return fmt.Errorf("feature flag toggle status=%d err=%v", status, err)
	}
	idPattern := regexp.MustCompile(`(?s)<code>` + regexp.QuoteMeta(name) + `</code>.*?name="id" value="([^"]+)"`)
	status, raw, err = requestBasic(ctx, "GET", base+"/admin/feature-flags", user, password, "", nil)
	match = idPattern.FindSubmatch(raw)
	if err != nil || status != http.StatusOK || len(match) != 2 || !bytes.Contains(raw, []byte("Enabled")) {
		return fmt.Errorf("feature flag toggle persistence status=%d err=%v", status, err)
	}
	if status, _, err = requestBasic(ctx, "POST", base+"/admin/feature-flags", user, password, "application/x-www-form-urlencoded", []byte(url.Values{"csrf": {csrf}, "action": {"delete"}, "id": {string(match[1])}}.Encode())); err != nil || status != http.StatusSeeOther {
		return fmt.Errorf("feature flag delete status=%d err=%v", status, err)
	}
	status, raw, err = requestBasic(ctx, "GET", base+"/admin/feature-flags", user, password, "", nil)
	if err != nil || status != http.StatusOK || bytes.Contains(raw, []byte(name)) {
		return fmt.Errorf("feature flag deletion status=%d err=%v", status, err)
	}
	return nil
}

func assertCoreMetrics(ctx context.Context, base, token string) error {
	want := []string{
		"realtime_connections_connected",
		"realtime_connections_global_connected",
		"realtime_tenants_connected",
		"realtime_channel_events",
		"realtime_channel_presence_events",
		"realtime_channel_db_events",
		"realtime_channel_joins",
		"realtime_channel_input_bytes",
		"realtime_channel_output_bytes",
		"realtime_channel_global_events",
		"realtime_channel_global_presence_events",
		"realtime_channel_global_db_events",
		"realtime_channel_global_joins",
		"realtime_channel_global_input_bytes",
		"realtime_channel_global_output_bytes",
		"realtime_payload_size",
		"realtime_tenants_payload_size",
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		status, raw, err := request(ctx, "GET", base+"/metrics", token, nil, nil)
		if err != nil || status != http.StatusOK {
			return fmt.Errorf("core metrics request status=%d err=%v", status, err)
		}
		missing := ""
		for _, name := range want {
			if !bytes.Contains(raw, []byte(name)) {
				missing = name
				break
			}
		}
		if missing == "" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("core metric family %s is missing", missing)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

type userBroadcast struct {
	Topic    string
	Event    string
	Encoding byte
	Metadata []byte
	Payload  []byte
}

type longPollResponse struct {
	Status   int      `json:"status"`
	Token    string   `json:"token"`
	Messages []string `json:"messages"`
}

func testLongPoll(ctx context.Context, base, apiKey string) error {
	endpoint := base + "/socket/longpoll?vsn=2.0.0&apikey=" + apiKey
	if err := testLongPollCORS(ctx, endpoint); err != nil {
		return err
	}
	if missing, err := longPollRequest(ctx, http.MethodPost, endpoint+"&token=missing", "application/x-ndjson", []byte("not-json")); err != nil || missing.Status != http.StatusGone {
		return fmt.Errorf("long-poll missing session: response=%#v err=%v", missing, err)
	}
	initial, err := longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || initial.Status != http.StatusGone || initial.Token == "" {
		return fmt.Errorf("long-poll open: response=%#v err=%v", initial, err)
	}
	endpoint += "&token=" + initial.Token
	timeoutStarted := time.Now()
	timedOut, err := longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	timeoutElapsed := time.Since(timeoutStarted)
	if err != nil || timedOut.Status != http.StatusNoContent || timedOut.Token != initial.Token || len(timedOut.Messages) != 0 || timeoutElapsed < 8*time.Second {
		return fmt.Errorf("long-poll empty timeout: response=%#v elapsed=%s err=%v", timedOut, timeoutElapsed, err)
	}
	posted, err := longPollRequest(ctx, http.MethodPost, endpoint, "application/x-ndjson; charset=utf-8", []byte("not-json"))
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("long-poll malformed message POST: response=%#v err=%v", posted, err)
	}
	heartbeat, _ := json.Marshal([]any{nil, "lp-after-malformed", "phoenix", "heartbeat", map[string]any{}})
	posted, err = longPollRequest(ctx, http.MethodPost, endpoint, "application/x-ndjson", heartbeat)
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("long-poll post-malformed heartbeat POST: response=%#v err=%v", posted, err)
	}
	polled, err := longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || polled.Status != http.StatusOK || !longPollHasEventRef(polled.Messages, "phx_reply", "") {
		return fmt.Errorf("long-poll malformed message survival GET: response=%#v err=%v", polled, err)
	}
	topic := "realtime:e2e-longpoll"
	join, _ := json.Marshal([]any{"lp", "lp", topic, "phx_join", map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": true, "ack": true}, "presence": map[string]any{"enabled": true, "key": "lp"}, "postgres_changes": []any{}}}})
	posted, err = longPollRequest(ctx, http.MethodPost, endpoint, "application/x-ndjson", join)
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("long-poll join POST: response=%#v err=%v", posted, err)
	}
	polled, err = longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || polled.Status != http.StatusOK || !longPollHasEventRef(polled.Messages, "phx_reply", "lp") || !longPollV2HasNullRef(polled.Messages, "presence_state", "lp") {
		return fmt.Errorf("long-poll join GET: response=%#v err=%v", polled, err)
	}
	broadcast, _ := json.Marshal([]any{"lp", "lp-b", topic, "broadcast", map[string]any{"type": "broadcast", "event": "long-poll", "payload": map[string]any{"ok": true}}})
	posted, err = longPollRequest(ctx, http.MethodPost, endpoint, "application/x-ndjson", broadcast)
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("long-poll broadcast POST: response=%#v err=%v", posted, err)
	}
	polled, err = longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || polled.Status != http.StatusOK || !longPollHasEventRef(polled.Messages, "broadcast", "") || !longPollHasEventRef(polled.Messages, "phx_reply", "lp") {
		return fmt.Errorf("long-poll broadcast GET: response=%#v err=%v", polled, err)
	}
	leave, _ := json.Marshal([]any{"lp", "lp-l", topic, "phx_leave", map[string]any{}})
	posted, err = longPollRequest(ctx, http.MethodPost, endpoint, "application/x-ndjson", leave)
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("long-poll leave POST: response=%#v err=%v", posted, err)
	}
	polled, err = longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || polled.Status != http.StatusOK || !longPollHasEventRef(polled.Messages, "phx_reply", "lp") || !longPollV2HasRef(polled.Messages, "phx_close", "lp", "lp") {
		return fmt.Errorf("long-poll leave GET: response=%#v err=%v", polled, err)
	}
	return nil
}

func testLongPollCORS(ctx context.Context, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodOptions, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("origin", "https://example.test")
	req.Header.Set("access-control-request-headers", "authorization,x-client-info")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK ||
		response.Header.Get("access-control-allow-origin") != "*" ||
		response.Header.Get("access-control-allow-headers") != "authorization,x-client-info" ||
		response.Header.Get("access-control-allow-methods") != "get, post, options" ||
		response.Header.Get("access-control-max-age") != "3600" {
		return fmt.Errorf("long-poll CORS mismatch: status=%d headers=%v", response.StatusCode, response.Header)
	}
	return nil
}

func testLongPollV1(ctx context.Context, base, apiKey string) error {
	endpoint := base + "/socket/longpoll?vsn=1.0.0&apikey=" + apiKey
	initial, err := longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || initial.Status != http.StatusGone || initial.Token == "" {
		return fmt.Errorf("V1 long-poll open: response=%#v err=%v", initial, err)
	}
	endpoint += "&token=" + initial.Token
	topic := "realtime:e2e-longpoll-v1"
	join, _ := json.Marshal(map[string]any{"join_ref": "lp-v1", "ref": "lp-v1", "topic": topic, "event": "phx_join", "payload": map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": true, "ack": true}, "presence": map[string]any{"enabled": true, "key": "lp-v1"}, "postgres_changes": []any{}}}})
	posted, err := longPollRequest(ctx, http.MethodPost, endpoint, "application/json", join)
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("V1 long-poll join POST: response=%#v err=%v", posted, err)
	}
	polled, err := longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || polled.Status != http.StatusOK || !longPollV1HasEventRef(polled.Messages, "phx_reply", "lp-v1") || !longPollV1HasNullRef(polled.Messages, "presence_state") {
		return fmt.Errorf("V1 long-poll join GET: response=%#v err=%v", polled, err)
	}
	broadcast, _ := json.Marshal(map[string]any{"join_ref": "lp-v1", "ref": "lp-v1-b", "topic": topic, "event": "broadcast", "payload": map[string]any{"type": "broadcast", "event": "long-poll-v1", "payload": map[string]any{"ok": true}}})
	posted, err = longPollRequest(ctx, http.MethodPost, endpoint, "application/json", broadcast)
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("V1 long-poll broadcast POST: response=%#v err=%v", posted, err)
	}
	polled, err = longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || polled.Status != http.StatusOK || !longPollV1HasEventRef(polled.Messages, "broadcast", "") || !longPollV1HasEventRef(polled.Messages, "phx_reply", "lp-v1-b") {
		return fmt.Errorf("V1 long-poll broadcast GET: response=%#v err=%v", polled, err)
	}
	leave, _ := json.Marshal(map[string]any{"join_ref": "lp-v1", "ref": "lp-v1-l", "topic": topic, "event": "phx_leave", "payload": map[string]any{}})
	posted, err = longPollRequest(ctx, http.MethodPost, endpoint, "application/json", leave)
	if err != nil || posted.Status != http.StatusOK {
		return fmt.Errorf("V1 long-poll leave POST: response=%#v err=%v", posted, err)
	}
	polled, err = longPollRequest(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil || polled.Status != http.StatusOK || !longPollV1HasEventRef(polled.Messages, "phx_reply", "lp-v1-l") || !longPollV1HasEventRef(polled.Messages, "phx_close", "lp-v1") {
		return fmt.Errorf("V1 long-poll leave GET: response=%#v err=%v", polled, err)
	}
	return nil
}

func longPollRequest(ctx context.Context, method, url, contentType string, body []byte) (longPollResponse, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return longPollResponse{}, err
	}
	if contentType != "" {
		req.Header.Set("content-type", contentType)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return longPollResponse{}, err
	}
	defer response.Body.Close()
	var payload longPollResponse
	err = json.NewDecoder(response.Body).Decode(&payload)
	if response.StatusCode != http.StatusOK && err == nil {
		err = fmt.Errorf("unexpected HTTP status %d", response.StatusCode)
	}
	return payload, err
}

func longPollHasEventRef(messages []string, event, joinRef string) bool {
	for _, message := range messages {
		var fields []json.RawMessage
		if json.Unmarshal([]byte(message), &fields) != nil || len(fields) < 5 {
			continue
		}
		var got, gotJoinRef string
		_ = json.Unmarshal(fields[0], &gotJoinRef)
		_ = json.Unmarshal(fields[3], &got)
		if got == event && gotJoinRef == joinRef {
			return true
		}
	}
	return false
}

func longPollV1HasEventRef(messages []string, event, ref string) bool {
	for _, message := range messages {
		var frame map[string]any
		if json.Unmarshal([]byte(message), &frame) != nil {
			continue
		}
		gotRef := ""
		if frame["ref"] != nil {
			gotRef = fmt.Sprint(frame["ref"])
		}
		if _, hasJoinRef := frame["join_ref"]; !hasJoinRef && frame["event"] == event && gotRef == ref {
			return true
		}
	}
	return false
}

func longPollV1HasNullRef(messages []string, event string) bool {
	for _, message := range messages {
		var frame map[string]any
		if json.Unmarshal([]byte(message), &frame) != nil {
			continue
		}
		if _, hasJoinRef := frame["join_ref"]; !hasJoinRef && frame["event"] == event {
			_, hasRef := frame["ref"]
			if hasRef && frame["ref"] == nil {
				return true
			}
		}
	}
	return false
}

func longPollV2HasNullRef(messages []string, event, joinRef string) bool {
	for _, message := range messages {
		var fields []json.RawMessage
		if json.Unmarshal([]byte(message), &fields) != nil || len(fields) < 5 {
			continue
		}
		var gotJoinRef, gotEvent string
		var gotRef any
		_ = json.Unmarshal(fields[0], &gotJoinRef)
		_ = json.Unmarshal(fields[1], &gotRef)
		_ = json.Unmarshal(fields[3], &gotEvent)
		if gotJoinRef == joinRef && gotEvent == event && gotRef == nil {
			return true
		}
	}
	return false
}

func longPollV2HasRef(messages []string, event, joinRef, ref string) bool {
	for _, message := range messages {
		var fields []json.RawMessage
		if json.Unmarshal([]byte(message), &fields) != nil || len(fields) < 5 {
			continue
		}
		var gotJoinRef, gotRef, gotEvent string
		_ = json.Unmarshal(fields[0], &gotJoinRef)
		_ = json.Unmarshal(fields[1], &gotRef)
		_ = json.Unmarshal(fields[3], &gotEvent)
		if gotJoinRef == joinRef && gotRef == ref && gotEvent == event {
			return true
		}
	}
	return false
}

func testCDCFilterOperators(ctx context.Context, wsBase, token string, database *pgx.Conn) error {
	tests := []struct {
		name   string
		filter func(uuid.UUID) string
	}{
		{"eq", func(uuid.UUID) string { return "score=eq.42" }},
		{"neq", func(uuid.UUID) string { return "score=neq.41" }},
		{"lt", func(uuid.UUID) string { return "score=lt.43" }},
		{"lte", func(uuid.UUID) string { return "score=lte.42" }},
		{"gt", func(uuid.UUID) string { return "score=gt.41" }},
		{"gte", func(uuid.UUID) string { return "score=gte.42" }},
		{"in", func(uuid.UUID) string { return "score=in.(1,42)" }},
		{"is-boolean", func(uuid.UUID) string { return "active=is.true" }},
		{"is-null", func(uuid.UUID) string { return "nullable_value=is.null" }},
		{"like", func(uuid.UUID) string { return "name=like.Operator%" }},
		{"ilike", func(uuid.UUID) string { return "name=ilike.operator%" }},
		{"match", func(uuid.UUID) string { return "name=match.^Operator" }},
		{"imatch", func(uuid.UUID) string { return "name=imatch.^operator" }},
		{"isdistinct", func(uuid.UUID) string { return "name=isdistinct.other" }},
		{"not", func(uuid.UUID) string { return "name=not.eq.other" }},
		{"and", func(uuid.UUID) string { return "score=gte.40,name=like.Operator%" }},
		{"uuid", func(id uuid.UUID) string { return "uid=eq." + id.String() }},
	}
	for index, test := range tests {
		uid := uuid.New()
		client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
		if err != nil {
			return fmt.Errorf("%s filter dial: %w", test.name, err)
		}
		topic := "realtime:e2e-filter-" + test.name
		ref := fmt.Sprintf("operator-%d", index)
		join := map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{map[string]any{"event": "INSERT", "schema": "public", "table": "e2e_filter_types", "filter": test.filter(uid)}}}}
		if err = send(client, []any{ref, ref, topic, "phx_join", join}); err != nil {
			client.CloseNow()
			return err
		}
		if reply, awaitErr := await(ctx, client, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
			client.CloseNow()
			return fmt.Errorf("%s filter join: reply=%#v err=%v", test.name, reply.Payload, awaitErr)
		}
		if err = awaitPostgresReady(ctx, client); err != nil {
			client.CloseNow()
			return fmt.Errorf("%s filter subscription: %w", test.name, err)
		}
		rowID := time.Now().UnixNano() + int64(index)
		name := fmt.Sprintf("OperatorABC%d", index)
		if _, err = database.Exec(ctx, `INSERT INTO public.e2e_filter_types(id,score,active,nullable_value,name,uid) VALUES($1,42,true,NULL,$2,$3)`, rowID, name, uid); err != nil {
			client.CloseNow()
			return err
		}
		change, awaitErr := await(ctx, client, "postgres_changes")
		client.CloseNow()
		if awaitErr != nil {
			return fmt.Errorf("%s filter delivery: %w", test.name, awaitErr)
		}
		data, _ := change.Payload["data"].(map[string]any)
		record, _ := data["record"].(map[string]any)
		if record["name"] != name {
			return fmt.Errorf("%s filter delivered wrong record: %#v", test.name, change.Payload)
		}
	}

	client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return err
	}
	defer client.CloseNow()
	invalid := map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{map[string]any{"event": "INSERT", "schema": "public", "table": "e2e_filter_types", "filter": "score=eq.not-an-integer"}}}}
	if err = send(client, []any{"invalid", "invalid", "realtime:e2e-filter-invalid", "phx_join", invalid}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, client, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("invalid filter channel join: reply=%#v err=%v", reply.Payload, awaitErr)
	}
	system, err := await(ctx, client, "system")
	if err != nil || system.Payload["status"] != "error" {
		return fmt.Errorf("invalid typed filter was not rejected: payload=%#v err=%v", system.Payload, err)
	}
	return nil
}

func testMultipleCDCSubscriptions(ctx context.Context, wsBase, token string, database *pgx.Conn) error {
	client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return err
	}
	defer client.CloseNow()
	value := fmt.Sprintf("multi-%d", time.Now().UnixNano())
	changes := []any{
		map[string]any{"event": "INSERT", "schema": "public", "table": "e2e_items", "filter": "value=eq." + value, "select": []string{"id"}},
		map[string]any{"event": "*", "schema": "public", "table": "e2e_items", "filter": "value=eq." + value, "select": []string{"id"}},
	}
	join := map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"enabled": false}, "postgres_changes": changes}}
	if err = send(client, []any{"multi", "multi", "realtime:e2e-multi-cdc", "phx_join", join}); err != nil {
		return err
	}
	reply, err := await(ctx, client, "phx_reply")
	if err != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("multiple CDC join: payload=%#v err=%v", reply.Payload, err)
	}
	response, _ := reply.Payload["response"].(map[string]any)
	joined, _ := response["postgres_changes"].([]any)
	wantIDs := map[string]bool{}
	for _, raw := range joined {
		item, _ := raw.(map[string]any)
		wantIDs[fmt.Sprint(item["id"])] = true
	}
	if len(wantIDs) != 2 {
		return fmt.Errorf("multiple CDC join IDs are not distinct numeric IDs: %#v", joined)
	}
	if err = awaitPostgresReady(ctx, client); err != nil {
		return err
	}
	rowID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_items(id,value) VALUES($1,$2)`, rowID, value); err != nil {
		return err
	}
	delivery, err := await(ctx, client, "postgres_changes")
	if err != nil {
		return err
	}
	ids, _ := delivery.Payload["ids"].([]any)
	if len(ids) != 2 {
		return fmt.Errorf("multiple CDC subscriptions were not aggregated: %#v", delivery.Payload)
	}
	for _, id := range ids {
		if !wantIDs[fmt.Sprint(id)] {
			return fmt.Errorf("CDC delivery ID %v was absent from join response: join=%#v delivery=%#v", id, joined, delivery.Payload)
		}
	}
	data, _ := delivery.Payload["data"].(map[string]any)
	record, _ := data["record"].(map[string]any)
	if len(record) != 1 || record["id"] == nil {
		return fmt.Errorf("multiple CDC selected-column projection mismatch: %#v", delivery.Payload)
	}
	return nil
}

func testCDCTransactionChunking(ctx context.Context, wsBase, token string, database *pgx.Conn) error {
	client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("CDC transaction dial: %w", err)
	}
	defer client.CloseNow()
	topic := "realtime:e2e-cdc-transaction"
	join := map[string]any{"config": map[string]any{
		"private":   false,
		"broadcast": map[string]any{"self": false, "ack": false},
		"presence":  map[string]any{"enabled": false},
		"postgres_changes": []any{map[string]any{
			"event": "INSERT", "schema": "public", "table": "e2e_items",
		}},
	}}
	if err = send(client, []any{"cdc-transaction", "cdc-transaction", topic, "phx_join", join}); err != nil {
		return err
	}
	if reply, awaitErr := await(ctx, client, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("CDC transaction join: frame=%#v err=%v", reply, awaitErr)
	}
	if err = awaitPostgresReady(ctx, client); err != nil {
		return fmt.Errorf("CDC transaction readiness: %w", err)
	}
	baseID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_items(id,value) SELECT $1::bigint+value,'chunked-transaction' FROM generate_series(1,40) value`, baseID); err != nil {
		return fmt.Errorf("CDC transaction insert: %w", err)
	}
	want := make(map[string]bool, 40)
	for i := int64(1); i <= 40; i++ {
		want[fmt.Sprint(baseID+i)] = true
	}
	for i := 0; i < 40; i++ {
		message, awaitErr := await(ctx, client, "postgres_changes")
		if awaitErr != nil {
			return fmt.Errorf("CDC transaction delivery %d: %w", i+1, awaitErr)
		}
		data, _ := message.Payload["data"].(map[string]any)
		record, _ := data["record"].(map[string]any)
		id := fmt.Sprint(record["id"])
		if !want[id] {
			return fmt.Errorf("CDC transaction unexpected or duplicate ID %q", id)
		}
		delete(want, id)
	}
	if len(want) != 0 {
		return fmt.Errorf("CDC transaction lost IDs: %v", want)
	}
	return nil
}

func awaitUserBroadcast(parent context.Context, c *websocket.Conn) (userBroadcast, error) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	for {
		typ, raw, err := c.Read(ctx)
		if err != nil {
			return userBroadcast{}, err
		}
		if typ != websocket.MessageBinary || len(raw) < 5 || raw[0] != 4 {
			continue
		}
		topicLen, eventLen, metadataLen := int(raw[1]), int(raw[2]), int(raw[3])
		offset := 5
		if offset+topicLen+eventLen+metadataLen > len(raw) {
			return userBroadcast{}, fmt.Errorf("truncated binary user broadcast")
		}
		out := userBroadcast{Encoding: raw[4]}
		out.Topic = string(raw[offset : offset+topicLen])
		offset += topicLen
		out.Event = string(raw[offset : offset+eventLen])
		offset += eventLen
		out.Metadata = append([]byte(nil), raw[offset:offset+metadataLen]...)
		offset += metadataLen
		out.Payload = append([]byte(nil), raw[offset:]...)
		return out, nil
	}
}

func testDatabaseBroadcastAdmission(ctx context.Context, base, wsBase, admin, token string, database *pgx.Conn) (resultErr error) {
	defer func() {
		restoreCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := setTenantBroadcastLimits(restoreCtx, base, admin, 3000, 100000); resultErr == nil && err != nil {
			resultErr = fmt.Errorf("restore database Broadcast limits: %w", err)
		}
	}()

	if err := setTenantBroadcastLimits(ctx, base, admin, 1, 100000); err != nil {
		return fmt.Errorf("set database Broadcast payload limit: %w", err)
	}
	payloadClient, err := openDatabaseBroadcastChannel(ctx, wsBase, token, "e2e-database-admission-payload", "payload-admission")
	if err != nil {
		return err
	}
	if _, err = database.Exec(ctx, `SELECT realtime.send($1::jsonb,$2,$3,false)`, `{"small":true}`, "payload-accepted", "e2e-database-admission-payload"); err != nil {
		payloadClient.CloseNow()
		return fmt.Errorf("small database Broadcast admission seed: %w", err)
	}
	accepted, err := awaitUserBroadcast(ctx, payloadClient)
	if err != nil || accepted.Event != "payload-accepted" || accepted.Encoding != 1 {
		payloadClient.CloseNow()
		return fmt.Errorf("small database Broadcast admission: frame=%#v err=%v", accepted, err)
	}
	if _, err = database.Exec(ctx, `SELECT realtime.send(jsonb_build_object('value',repeat('x',2000)),$1,$2,false)`, "payload-rejected", "e2e-database-admission-payload"); err != nil {
		payloadClient.CloseNow()
		return fmt.Errorf("oversized database Broadcast admission seed: %w", err)
	}
	if err = expectNoUserBroadcast(ctx, payloadClient, 2*time.Second); err != nil {
		payloadClient.CloseNow()
		return fmt.Errorf("oversized database Broadcast was delivered: %w", err)
	}
	payloadClient.CloseNow()

	if err = setTenantBroadcastLimits(ctx, base, admin, 3000, 1); err != nil {
		return fmt.Errorf("set database Broadcast rate limit: %w", err)
	}
	rateClient, err := openDatabaseBroadcastChannel(ctx, wsBase, token, "e2e-database-admission-rate", "rate-admission")
	if err != nil {
		return err
	}
	if _, err = database.Exec(ctx, `SELECT realtime.send(jsonb_build_object('sequence',value),$1,$2,false) FROM generate_series(1,10) value`, "rate-prime", "e2e-database-admission-rate"); err != nil {
		rateClient.CloseNow()
		return fmt.Errorf("database Broadcast rate seed: %w", err)
	}
	for i := 0; i < 10; i++ {
		message, awaitErr := awaitUserBroadcast(ctx, rateClient)
		if awaitErr != nil || message.Event != "rate-prime" {
			rateClient.CloseNow()
			return fmt.Errorf("database Broadcast rate seed delivery %d: frame=%#v err=%v", i+1, message, awaitErr)
		}
	}
	// Native samples the shared events counter every five seconds. Wait beyond
	// one full tick so both implementations evaluate the completed bucket.
	select {
	case <-ctx.Done():
		rateClient.CloseNow()
		return ctx.Err()
	case <-time.After(6 * time.Second):
	}
	if _, err = database.Exec(ctx, `SELECT realtime.send($1::jsonb,$2,$3,false)`, `{"blocked":true}`, "rate-rejected", "e2e-database-admission-rate"); err != nil {
		rateClient.CloseNow()
		return fmt.Errorf("database Broadcast rate rejection seed: %w", err)
	}
	if err = expectNoUserBroadcast(ctx, rateClient, 2*time.Second); err != nil {
		rateClient.CloseNow()
		return fmt.Errorf("rate-limited database Broadcast was delivered: %w", err)
	}
	rateClient.CloseNow()

	cdcClient, err := openDatabaseRateCDCChannel(ctx, wsBase, token, "e2e-database-rate-cdc")
	if err != nil {
		return err
	}
	baseID := time.Now().UnixNano()
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_items(id,value) SELECT $1::bigint+value,'db-rate-prime' FROM generate_series(1,10) value`, baseID); err != nil {
		cdcClient.CloseNow()
		return fmt.Errorf("PostgreSQL Changes rate seed: %w", err)
	}
	for i := 0; i < 10; i++ {
		if _, awaitErr := await(ctx, cdcClient, "postgres_changes"); awaitErr != nil {
			cdcClient.CloseNow()
			return fmt.Errorf("PostgreSQL Changes rate seed delivery %d: %w", i+1, awaitErr)
		}
	}
	select {
	case <-ctx.Done():
		cdcClient.CloseNow()
		return ctx.Err()
	case <-time.After(6 * time.Second):
	}
	if _, err = database.Exec(ctx, `INSERT INTO public.e2e_items(id,value) VALUES($1,'db-rate-rejected')`, baseID+100); err != nil {
		cdcClient.CloseNow()
		return fmt.Errorf("PostgreSQL Changes rate rejection seed: %w", err)
	}
	if err = expectNoEvent(ctx, cdcClient, "postgres_changes", 2*time.Second); err != nil {
		cdcClient.CloseNow()
		return fmt.Errorf("rate-limited PostgreSQL Change was delivered: %w", err)
	}
	cdcClient.CloseNow()
	return nil
}

func setTenantBroadcastLimits(ctx context.Context, base, admin string, maxPayloadKB, maxEventsPerSecond int) error {
	body := map[string]any{"tenant": map[string]any{
		"max_payload_size_in_kb": maxPayloadKB,
		"max_events_per_second":  maxEventsPerSecond,
	}}
	status, raw, err := request(ctx, http.MethodPatch, base+"/api/tenants/tenant-one", admin, body, nil)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("tenant update status=%d body=%s err=%v", status, raw, err)
	}
	status, raw, err = request(ctx, http.MethodPost, base+"/api/tenants/tenant-one/reload", admin, nil, nil)
	if err != nil || status != http.StatusNoContent {
		return fmt.Errorf("tenant reload status=%d body=%s err=%v", status, raw, err)
	}
	return nil
}

func openDatabaseBroadcastChannel(ctx context.Context, wsBase, token, channel, ref string) (*websocket.Conn, error) {
	client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return nil, fmt.Errorf("database Broadcast admission dial: %w", err)
	}
	topic := "realtime:" + channel
	join := map[string]any{"config": map[string]any{
		"private":          false,
		"broadcast":        map[string]any{"self": false, "ack": false},
		"presence":         map[string]any{"enabled": false},
		"postgres_changes": []any{},
	}}
	if err = send(client, []any{ref, ref, topic, "phx_join", join}); err != nil {
		client.CloseNow()
		return nil, err
	}
	if reply, awaitErr := await(ctx, client, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		client.CloseNow()
		return nil, fmt.Errorf("database Broadcast admission join: frame=%#v err=%v", reply, awaitErr)
	}
	// The native Broadcast Changes replication connection starts
	// asynchronously and has no protocol readiness frame.
	select {
	case <-ctx.Done():
		client.CloseNow()
		return nil, ctx.Err()
	case <-time.After(time.Second):
	}
	return client, nil
}

func openDatabaseRateCDCChannel(ctx context.Context, wsBase, token, ref string) (*websocket.Conn, error) {
	client, err := dial(ctx, wsBase+"?vsn=2.0.0&apikey="+token)
	if err != nil {
		return nil, fmt.Errorf("PostgreSQL Changes rate dial: %w", err)
	}
	topic := "realtime:e2e-database-rate-cdc"
	join := map[string]any{"config": map[string]any{
		"private":   false,
		"broadcast": map[string]any{"self": false, "ack": false},
		"presence":  map[string]any{"enabled": false},
		"postgres_changes": []any{map[string]any{
			"event": "INSERT", "schema": "public", "table": "e2e_items",
		}},
	}}
	if err = send(client, []any{ref, ref, topic, "phx_join", join}); err != nil {
		client.CloseNow()
		return nil, err
	}
	if reply, awaitErr := await(ctx, client, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		client.CloseNow()
		return nil, fmt.Errorf("PostgreSQL Changes rate join: frame=%#v err=%v", reply, awaitErr)
	}
	if err = awaitPostgresReady(ctx, client); err != nil {
		client.CloseNow()
		return nil, fmt.Errorf("PostgreSQL Changes rate readiness: %w", err)
	}
	return client, nil
}

func expectNoUserBroadcast(parent context.Context, c *websocket.Conn, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	for {
		typ, raw, err := c.Read(ctx)
		if err != nil {
			if ctx.Err() == context.DeadlineExceeded {
				return nil
			}
			return err
		}
		if typ == websocket.MessageBinary && len(raw) >= 5 && raw[0] == 4 {
			return fmt.Errorf("unexpected type-4 frame (%d bytes)", len(raw))
		}
	}
}

func expectNoEvent(parent context.Context, c *websocket.Conn, event string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	for {
		message, err := readFrame(ctx, c, timeout)
		if err != nil {
			if ctx.Err() == context.DeadlineExceeded {
				return nil
			}
			return err
		}
		if message.Event == event {
			return fmt.Errorf("unexpected %s frame", event)
		}
	}
}

func testV1(ctx context.Context, wsBase, token, tenantSecret string) error {
	separator := "?"
	if strings.Contains(wsBase, "?") {
		separator = "&"
	}
	c, err := dial(ctx, wsBase+separator+"vsn=1.0.0&apikey="+token)
	if err != nil {
		return fmt.Errorf("V1 dial: %w", err)
	}
	defer c.CloseNow()
	topic := "realtime:e2e-v1"
	join := map[string]any{"join_ref": "v1", "ref": "v1", "topic": topic, "event": "phx_join", "payload": map[string]any{"config": map[string]any{"private": false, "broadcast": map[string]any{"self": true, "ack": true}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{}}}}
	if err := send(c, join); err != nil {
		return err
	}
	if reply, err := awaitV1(ctx, c, "phx_reply"); err != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("V1 join: reply=%#v err=%v", reply.Payload, err)
	}
	message := map[string]any{"join_ref": "v1", "ref": "v1-b", "topic": topic, "event": "broadcast", "payload": map[string]any{"type": "broadcast", "event": "v1-event", "payload": map[string]any{"ok": true}}}
	if err := send(c, message); err != nil {
		return err
	}
	broadcast, err := awaitV1(ctx, c, "broadcast")
	if err != nil || broadcast.Payload["event"] != "v1-event" {
		return fmt.Errorf("V1 broadcast: payload=%#v err=%v", broadcast.Payload, err)
	}
	aliceToken := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "alice", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	bobToken := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "sub": "bob", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	privateTopic := "realtime:private-v1-refresh"
	privateJoin := map[string]any{"join_ref": "v1-private", "ref": "v1-private", "topic": privateTopic, "event": "phx_join", "payload": map[string]any{"access_token": aliceToken, "config": map[string]any{"private": true, "broadcast": map[string]any{"self": false, "ack": true}}}}
	if err = send(c, privateJoin); err != nil {
		return err
	}
	if reply, awaitErr := awaitV1(ctx, c, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("V1 private refresh setup: frame=%#v err=%v", reply, awaitErr)
	}
	refresh := map[string]any{"join_ref": "v1-private", "ref": "v1-private-refresh", "topic": privateTopic, "event": "access_token", "payload": map[string]any{"access_token": bobToken}}
	if err = send(c, refresh); err != nil {
		return err
	}
	if system, awaitErr := awaitV1(ctx, c, "system"); awaitErr != nil || system.Topic != privateTopic || system.Payload["message"] != "You do not have permissions to read from this Channel topic: private-v1-refresh" {
		return fmt.Errorf("V1 private read revocation: frame=%#v err=%v", system, awaitErr)
	}
	if closed, awaitErr := awaitV1(ctx, c, "phx_close"); awaitErr != nil || closed.Topic != privateTopic {
		return fmt.Errorf("V1 revoked channel close: frame=%#v err=%v", closed, awaitErr)
	}
	expiryTopic := "realtime:token-expiry-v1"
	short := sign(tenantSecret, jwt.MapClaims{"role": "authenticated", "iat": time.Now().Unix(), "exp": time.Now().Add(2 * time.Second).Unix()})
	expiryJoin := map[string]any{"join_ref": "v1-expiry", "ref": "v1-expiry", "topic": expiryTopic, "event": "phx_join", "payload": map[string]any{"access_token": short}}
	if err = send(c, expiryJoin); err != nil {
		return err
	}
	if reply, awaitErr := awaitV1(ctx, c, "phx_reply"); awaitErr != nil || reply.Payload["status"] != "ok" {
		return fmt.Errorf("V1 expiry setup: frame=%#v err=%v", reply, awaitErr)
	}
	for {
		system, awaitErr := awaitV1(ctx, c, "system")
		if awaitErr != nil {
			return fmt.Errorf("V1 token expiry system: frame=%#v err=%v", system, awaitErr)
		}
		// Native V1 can first emit its legacy postgres_changes subscription
		// status for a minimally configured channel. Token confirmation is a
		// separate channel-level system event and is the contract under test.
		if system.Topic == expiryTopic && system.Payload["extension"] == "system" && strings.Contains(fmt.Sprint(system.Payload["message"]), "Token has expired") {
			break
		}
	}
	if closed, awaitErr := awaitV1(ctx, c, "phx_close"); awaitErr != nil || closed.Topic != expiryTopic {
		return fmt.Errorf("V1 expired channel close: frame=%#v err=%v", closed, awaitErr)
	}
	return nil
}

func awaitV1(parent context.Context, c *websocket.Conn, event string) (frame, error) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	for {
		_, raw, err := c.Read(ctx)
		if err != nil {
			return frame{}, err
		}
		var f frame
		var wire struct {
			JoinRef any            `json:"join_ref"`
			Ref     any            `json:"ref"`
			Topic   string         `json:"topic"`
			Event   string         `json:"event"`
			Payload map[string]any `json:"payload"`
		}
		if json.Unmarshal(raw, &wire) != nil || wire.Event == "" {
			continue
		}
		f = frame{JoinRef: wire.JoinRef, Ref: wire.Ref, Topic: wire.Topic, Event: wire.Event, Payload: wire.Payload}
		if f.Event == event {
			return f, nil
		}
	}
}

func dial(ctx context.Context, url string) (*websocket.Conn, error) {
	return dialHeaders(ctx, url, nil)
}

func dialHeaders(ctx context.Context, url string, headers http.Header) (*websocket.Conn, error) {
	c, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: headers})
	if c != nil {
		c.SetReadLimit(2 * 1024 * 1024)
	}
	return c, err
}
func send(c *websocket.Conn, v any) error {
	raw, _ := json.Marshal(v)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.Write(ctx, websocket.MessageText, raw)
}
func await(parent context.Context, c *websocket.Conn, event string) (frame, error) {
	for {
		f, err := readFrame(parent, c, 15*time.Second)
		if err != nil {
			return frame{}, err
		}
		if f.Event == event {
			return f, nil
		}
	}
}

func awaitJoinReady(parent context.Context, c *websocket.Conn, joinRef string) error {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	presenceReady, postgresReady := false, false
	for !presenceReady || !postgresReady {
		f, err := readFrame(ctx, c, 30*time.Second)
		if err != nil {
			return err
		}
		if fmt.Sprint(f.JoinRef) != joinRef {
			return fmt.Errorf("%s join_ref mismatch: got %#v want %q", f.Event, f.JoinRef, joinRef)
		}
		switch f.Event {
		case "presence_state":
			presenceReady = true
		case "system":
			if f.Payload["extension"] != "postgres_changes" {
				continue
			}
			if f.Payload["status"] != "ok" {
				return fmt.Errorf("postgres subscription rejected: %#v", f.Payload)
			}
			postgresReady = true
		}
	}
	return nil
}

func awaitPostgresReady(parent context.Context, c *websocket.Conn) error {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	for {
		f, err := readFrame(ctx, c, 30*time.Second)
		if err != nil {
			return err
		}
		if f.Event != "system" || f.Payload["extension"] != "postgres_changes" {
			continue
		}
		if f.Payload["status"] != "ok" {
			return fmt.Errorf("postgres subscription rejected: %#v", f.Payload)
		}
		return nil
	}
}

func readFrame(parent context.Context, c *websocket.Conn, timeout time.Duration) (frame, error) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	for {
		typ, raw, err := c.Read(ctx)
		if err != nil {
			return frame{}, err
		}
		if typ != websocket.MessageText {
			continue
		}
		var fields []json.RawMessage
		if json.Unmarshal(raw, &fields) != nil || len(fields) < 5 {
			continue
		}
		var f frame
		json.Unmarshal(fields[0], &f.JoinRef)
		json.Unmarshal(fields[1], &f.Ref)
		json.Unmarshal(fields[2], &f.Topic)
		json.Unmarshal(fields[3], &f.Event)
		decoder := json.NewDecoder(bytes.NewReader(fields[4]))
		decoder.UseNumber()
		_ = decoder.Decode(&f.Payload)
		return f, nil
	}
}
func request(ctx context.Context, method, url, token string, body any, rawBody []byte) (int, []byte, error) {
	var reader io.Reader
	if rawBody != nil {
		reader = bytes.NewReader(rawBody)
	} else if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("content-type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

func requestHost(ctx context.Context, method, target, host, token string, body any) (int, []byte, error) {
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	req.Host = host
	req.Header.Set("authorization", "Bearer "+token)
	req.Header.Set("content-type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	response, err := io.ReadAll(resp.Body)
	return resp.StatusCode, response, err
}

func requestHeaders(ctx context.Context, method, target string, headers http.Header) (int, []byte, error) {
	status, raw, _, err := requestHeadersResponse(ctx, method, target, headers)
	return status, raw, err
}

func requestHeadersResponse(ctx context.Context, method, target string, headers http.Header) (int, []byte, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header = headers.Clone()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, resp.Header.Clone(), err
}

func requestContentType(ctx context.Context, method, url, token, contentType string, rawBody []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(rawBody))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("authorization", "Bearer "+token)
	req.Header.Set("content-type", contentType)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

func requestBasic(ctx context.Context, method, target, user, password, contentType string, body []byte) (int, []byte, error) {
	status, raw, _, err := requestBasicResponse(ctx, method, target, user, password, contentType, body)
	return status, raw, err

}

func requestBasicResponse(ctx context.Context, method, target, user, password, contentType string, body []byte) (int, []byte, string, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return 0, nil, "", err
	}
	if user != "" || password != "" {
		req.SetBasicAuth(user, password)
	}
	if contentType != "" {
		req.Header.Set("content-type", contentType)
	}
	client := &http.Client{CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, resp.Header.Get("location"), err
}
func waitHealth(ctx context.Context, url string) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		status, _, err := request(ctx, "GET", url, "", nil, nil)
		if err == nil && status == 200 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func testRequestIDs(ctx context.Context, base string) error {
	checks := []struct {
		name    string
		headers http.Header
		want    string
	}{
		{name: "generated", headers: http.Header{}},
		{name: "request header", headers: http.Header{"X-Request-Id": {"header-request-id-123"}}, want: "header-request-id-123"},
		{name: "baggage precedence", headers: http.Header{"X-Request-Id": {"header-request-id-123"}, "Baggage": {"other=a,request-id=encoded%2Drequest%2D123;property=value"}}, want: "encoded-request-123"},
		{name: "invalid baggage fallback", headers: http.Header{"X-Request-Id": {"header-request-id-123"}, "Baggage": {"request-id=short"}}, want: "header-request-id-123"},
	}
	for _, check := range checks {
		status, _, responseHeaders, err := requestHeadersResponse(ctx, http.MethodGet, base+"/healthcheck", check.headers)
		got := responseHeaders.Get("x-request-id")
		if err != nil || status != http.StatusOK || check.want != "" && got != check.want || check.want == "" && len(got) != 20 {
			return fmt.Errorf("request ID %s status=%d got=%q want=%q err=%v", check.name, status, got, check.want, err)
		}
	}
	return nil
}
func sign(secret string, claims jwt.MapClaims) string {
	raw, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
	return raw
}
func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
