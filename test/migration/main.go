package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
	"github.com/supabase-community/go-realtime/internal/tenant"
	"github.com/supabase-community/go-realtime/internal/tenantdb"
)

const databaseName = "go_realtime_native_schema_test"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "MIGRATION E2E FAILED:", err)
		os.Exit(1)
	}
	fmt.Println("MIGRATION E2E PASS: fresh tenant schema, 76 baseline versions, optional supabase_realtime_admin migration, native dedicated Broadcast publication, partitions, functions, payload IDs, and control migration count")
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	adminDSN := env("ADMIN_DATABASE_URL", "postgres://postgres:postgres@localhost:25432/postgres?sslmode=disable")
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		return err
	}
	defer admin.Close(context.Background())
	if _, err = admin.Exec(ctx, `DROP DATABASE IF EXISTS go_realtime_native_schema_test WITH (FORCE)`); err != nil {
		return err
	}
	if _, err = admin.Exec(ctx, `CREATE DATABASE go_realtime_native_schema_test`); err != nil {
		return err
	}
	if _, err = admin.Exec(ctx, `GRANT CREATE ON DATABASE go_realtime_native_schema_test TO supabase_realtime_admin`); err != nil {
		return err
	}
	tenantDSN := env("TENANT_DATABASE_URL", "postgres://supabase_admin:postgres@localhost:25432/"+databaseName+"?sslmode=disable")
	setupDB, err := pgx.Connect(ctx, tenantDSN)
	if err != nil {
		return err
	}
	if _, err = setupDB.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS extensions; CREATE SCHEMA IF NOT EXISTS auth`); err != nil {
		setupDB.Close(context.Background())
		return fmt.Errorf("prepare Supabase tenant schemas: %w", err)
	}
	setupDB.Close(context.Background())
	defer func() {
		cleanup, cleanupErr := pgx.Connect(context.Background(), adminDSN)
		if cleanupErr == nil {
			_, _ = cleanup.Exec(context.Background(), `DROP DATABASE IF EXISTS go_realtime_native_schema_test WITH (FORCE)`)
			cleanup.Close(context.Background())
		}
	}()

	base := env("REALTIME_URL", "http://localhost:14000")
	secret := env("ADMIN_JWT_SECRET", "super-secret-jwt-token-with-at-least-32-characters-long")
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"role": "authenticated", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(secret))
	if err != nil {
		return err
	}
	tenantID := "migration-schema-test"
	defer func() {
		_, _, _ = request(context.Background(), http.MethodDelete, base+"/api/tenants/"+tenantID, token, nil)
	}()
	body := map[string]any{"tenant": map[string]any{
		"external_id": tenantID,
		"jwt_secret":  "migration-test-secret",
		"extensions": []any{map[string]any{"type": "postgres_cdc_rls", "settings": map[string]any{
			"region": "local", "db_host": env("TENANT_DB_HOST", "localhost"), "db_port": "5432",
			"db_name": databaseName, "db_user": "supabase_admin", "db_password": "postgres",
			"db_user_realtime": "supabase_realtime_admin", "db_pass_realtime": "postgres",
			"ssl_enforced": false, "publication": "supabase_realtime", "slot_name": "migration_schema_test_slot",
		}}},
	}}
	status, raw, err := request(ctx, http.MethodPost, base+"/api/tenants", token, body)
	if err != nil || status != http.StatusCreated {
		return fmt.Errorf("create tenant: status=%d body=%s err=%v", status, raw, err)
	}

	db, err := pgx.Connect(ctx, tenantDSN)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	var relkind string
	var migrationCount, partitionCount int
	if err = db.QueryRow(ctx, `SELECT relkind::text FROM pg_class WHERE oid='realtime.messages'::regclass`).Scan(&relkind); err != nil || relkind != "p" {
		return fmt.Errorf("messages relkind=%q err=%v", relkind, err)
	}
	if err = db.QueryRow(ctx, `SELECT count(*) FROM realtime.schema_migrations`).Scan(&migrationCount); err != nil || migrationCount != 76 {
		return fmt.Errorf("migration count=%d err=%v", migrationCount, err)
	}
	if err = db.QueryRow(ctx, `SELECT count(*) FROM pg_inherits WHERE inhparent='realtime.messages'::regclass`).Scan(&partitionCount); err != nil || partitionCount != 5 {
		return fmt.Errorf("partition count=%d err=%v", partitionCount, err)
	}
	var broadcastPublication, messagesInChangesPublication bool
	if err = db.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM pg_publication_rel pr JOIN pg_publication p ON p.oid=pr.prpubid WHERE p.pubname='supabase_realtime_messages_publication' AND pr.prrelid='realtime.messages'::regclass),
		EXISTS(SELECT 1 FROM pg_publication_rel pr JOIN pg_publication p ON p.oid=pr.prpubid WHERE p.pubname='supabase_realtime' AND pr.prrelid='realtime.messages'::regclass)`).Scan(&broadcastPublication, &messagesInChangesPublication); err != nil || !broadcastPublication || messagesInChangesPublication {
		return fmt.Errorf("publication contract: broadcast=%v changes_contains_messages=%v err=%v", broadcastPublication, messagesInChangesPublication, err)
	}
	var contractOK bool
	if err = db.QueryRow(ctx, `SELECT
		to_regprocedure('realtime.send(jsonb,text,text,boolean)') IS NOT NULL
		AND to_regprocedure('realtime.send_binary(bytea,text,text,boolean)') IS NOT NULL
		AND to_regprocedure('realtime.broadcast_changes(text,text,text,text,text,record,record,text)') IS NOT NULL
		AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='realtime' AND table_name='subscription' AND column_name='selected_columns')
		AND EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname='realtime' AND indexname='messages_inserted_at_topic_index')`).Scan(&contractOK); err != nil || !contractOK {
		return fmt.Errorf("native schema contract=%v err=%v", contractOK, err)
	}
	runtimeDB, err := pgx.Connect(ctx, env("TENANT_RUNTIME_DATABASE_URL", "postgres://supabase_realtime_admin:postgres@localhost:25432/"+databaseName+"?sslmode=disable"))
	if err != nil {
		return err
	}
	defer runtimeDB.Close(context.Background())
	if _, err = runtimeDB.Exec(ctx, `SELECT realtime.send('{"hello":"world"}'::jsonb,'migration-test','migration-topic',true)`); err != nil {
		return fmt.Errorf("realtime.send: %w", err)
	}
	var id, payloadID string
	if err = db.QueryRow(ctx, `SELECT id::text, payload->>'id' FROM realtime.messages WHERE topic='migration-topic'`).Scan(&id, &payloadID); err != nil || id != payloadID {
		return fmt.Errorf("native send payload id row=%q payload=%q err=%v", id, payloadID, err)
	}
	var controlCount int
	if err = admin.QueryRow(ctx, `SELECT migrations_ran FROM _realtime.tenants WHERE external_id=$1`, tenantID).Scan(&controlCount); err != nil || controlCount != 76 {
		return fmt.Errorf("control migrations_ran=%d err=%v", controlCount, err)
	}
	if _, err = db.Exec(ctx, `CREATE TABLE realtime.messages_2000_01_01 PARTITION OF realtime.messages FOR VALUES FROM ('2000-01-01') TO ('2000-01-02')`); err != nil {
		return fmt.Errorf("create expired partition fixture: %w", err)
	}
	if _, err = db.Exec(ctx, `ALTER TABLE realtime.messages_2000_01_01 OWNER TO supabase_realtime_admin`); err != nil {
		return fmt.Errorf("align expired partition fixture owner: %w", err)
	}
	manager := tenantdb.NewManager()
	defer manager.Close()
	maintenanceTenant := tenant.Tenant{ExternalID: tenantID, Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{
		"db_host": env("MIGRATION_DB_HOST", "localhost"), "db_port": env("MIGRATION_DB_PORT", "25432"),
		"db_name": databaseName, "db_user": "supabase_admin", "db_password": "postgres",
		"db_user_realtime": "supabase_realtime_admin", "db_pass_realtime": "postgres",
	}}}}
	if err = manager.Maintain(ctx, maintenanceTenant, time.Now().UTC()); err != nil {
		return fmt.Errorf("tenant maintenance: %w", err)
	}
	var expiredDropped bool
	if err = db.QueryRow(ctx, `SELECT to_regclass('realtime.messages_2000_01_01') IS NULL`).Scan(&expiredDropped); err != nil || !expiredDropped {
		return fmt.Errorf("expired partition dropped=%v err=%v", expiredDropped, err)
	}
	status, raw, err = request(ctx, http.MethodPost, base+"/api/tenants", token, body)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("idempotent tenant update: status=%d body=%s err=%v", status, raw, err)
	}
	tenantBody := body["tenant"].(map[string]any)
	tenantBody["feature_flags"] = map[string]any{"use_supabase_realtime_admin": true}
	status, raw, err = request(ctx, http.MethodPost, base+"/api/tenants", token, body)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("enable optional admin migration: status=%d body=%s err=%v", status, raw, err)
	}
	var optionalContract bool
	if err = db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM realtime.schema_migrations) = 77
		AND (SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid='realtime.messages'::regclass) = 'supabase_realtime_admin'
		AND (SELECT bool_and(pg_get_userbyid(child.relowner) = 'supabase_realtime_admin')
		     FROM pg_inherits JOIN pg_class child ON child.oid=inhrelid
		     WHERE inhparent='realtime.messages'::regclass)
		AND (SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE oid='realtime.check_equality_op(realtime.equality_op,regtype,text,text,boolean)'::regprocedure) = 'supabase_realtime_admin'
		AND NOT has_table_privilege('anon', 'realtime.schema_migrations', 'SELECT')`).Scan(&optionalContract); err != nil || !optionalContract {
		return fmt.Errorf("optional admin migration contract=%v err=%v", optionalContract, err)
	}
	if err = admin.QueryRow(ctx, `SELECT migrations_ran FROM _realtime.tenants WHERE external_id=$1`, tenantID).Scan(&controlCount); err != nil || controlCount != 77 {
		return fmt.Errorf("optional control migrations_ran=%d err=%v", controlCount, err)
	}
	status, raw, err = request(ctx, http.MethodPost, base+"/api/tenants", token, body)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("optional migration idempotent update: status=%d body=%s err=%v", status, raw, err)
	}
	return nil
}

func request(ctx context.Context, method, url, token string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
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
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	return response.StatusCode, raw, err
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
