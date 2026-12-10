package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	capacityTenant = "load-capacity"
	hotTenant      = "load-hot"
	lowTenantCount = 10
	loadUser       = "load-user"
)

type runner struct {
	cfg          config
	db           *pgxpool.Pool
	adminToken   string
	userToken    string
	serviceToken string
	httpClient   *http.Client
}

func newRunner(ctx context.Context, cfg config) (*runner, error) {
	db, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return nil, err
	}
	r := &runner{
		cfg: cfg, db: db, httpClient: &http.Client{Timeout: 20 * time.Second},
		adminToken:   signToken(cfg.AdminSecret, "service_role", "load-admin", 48*time.Hour),
		userToken:    signToken(cfg.TenantSecret, "authenticated", loadUser, 48*time.Hour),
		serviceToken: signToken(cfg.TenantSecret, "service_role", "load-service", 48*time.Hour),
	}
	return r, nil
}

func (r *runner) Close() { r.db.Close() }

func (r *runner) prepare(ctx context.Context) error {
	deadline, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for _, endpoint := range r.cfg.HTTPURLs {
		if err := waitHTTP(deadline, endpoint+"/healthcheck"); err != nil {
			return err
		}
	}
	if err := r.db.Ping(deadline); err != nil {
		return fmt.Errorf("load database: %w", err)
	}
	if err := r.upsertTenant(deadline, capacityTenant, nil, 2500); err != nil {
		return err
	}
	hotSettings := map[string]any{
		"region": "load", "db_host": "postgres", "db_port": "5432", "db_name": "postgres",
		"db_user": "supabase_admin", "db_password": "postgres", "db_user_realtime": "supabase_realtime_admin", "db_pass_realtime": "postgres",
		"ssl_enforced": false, "publication": "supabase_realtime", "slot_name": "load_realtime_slot",
		"poll_max_changes": 1000, "poll_max_record_bytes": 10_000_000, "db_pool": 10, "subs_pool_size": 10, "db_queue_target": 1000,
	}
	if err := r.upsertTenant(deadline, hotTenant, hotSettings, 2500); err != nil {
		return err
	}
	for i := 0; i < lowTenantCount; i++ {
		if err := r.upsertTenant(deadline, fmt.Sprintf("load-low-%02d", i), nil, 250); err != nil {
			return err
		}
	}
	if err := r.waitTenantSchema(deadline); err != nil {
		return err
	}
	return r.prepareTenantDatabase(deadline)
}

func (r *runner) upsertTenant(ctx context.Context, externalID string, settings map[string]any, maxUsers int) error {
	tenant := map[string]any{
		"external_id": externalID, "jwt_secret": r.cfg.TenantSecret,
		"max_concurrent_users": maxUsers, "max_events_per_second": 1_000_000,
		"max_presence_events_per_second": 1_000_000, "max_joins_per_second": 1_000_000,
		"max_payload_size_in_kb": 3000, "max_channels_per_client": 100,
		"client_presence_window_ms": 1000, "max_client_presence_events_per_window": 1000,
	}
	if settings != nil {
		tenant["extensions"] = []any{map[string]any{"type": "postgres_cdc_rls", "settings": settings}}
	} else {
		tenant["extensions"] = []any{}
	}
	status, body, err := r.request(ctx, http.MethodPost, r.cfg.HTTPURLs[0]+"/api/tenants", r.adminToken, map[string]any{"tenant": tenant})
	if err != nil || status != http.StatusOK && status != http.StatusCreated {
		return fmt.Errorf("upsert tenant %s: status=%d err=%v body=%s", externalID, status, err, body)
	}
	return nil
}

func (r *runner) waitTenantSchema(ctx context.Context) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		var ready bool
		err := r.db.QueryRow(ctx, `SELECT to_regclass('realtime.messages') IS NOT NULL`).Scan(&ready)
		if err == nil && ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait tenant schema: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (r *runner) prepareTenantDatabase(ctx context.Context) error {
	statements := []string{
		`GRANT USAGE ON SCHEMA realtime, public TO authenticated`,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON realtime.messages TO authenticated`,
		`DROP POLICY IF EXISTS load_messages_select ON realtime.messages`,
		`DROP POLICY IF EXISTS load_messages_insert ON realtime.messages`,
		`CREATE POLICY load_messages_select ON realtime.messages FOR SELECT TO authenticated USING (current_setting('request.jwt.claim.sub',true)= 'load-user')`,
		`CREATE POLICY load_messages_insert ON realtime.messages FOR INSERT TO authenticated WITH CHECK (current_setting('request.jwt.claim.sub',true)= 'load-user')`,
		`CREATE TABLE IF NOT EXISTS public.load_cdc(id bigint PRIMARY KEY, owner text NOT NULL, seq bigint NOT NULL, sent_ns text NOT NULL, payload text NOT NULL)`,
		`ALTER TABLE public.load_cdc ENABLE ROW LEVEL SECURITY`,
		`GRANT SELECT ON public.load_cdc TO authenticated`,
		`DROP POLICY IF EXISTS load_cdc_select ON public.load_cdc`,
		`CREATE POLICY load_cdc_select ON public.load_cdc FOR SELECT TO authenticated USING (owner=current_setting('request.jwt.claim.sub',true))`,
		`TRUNCATE public.load_cdc`,
		`DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname='supabase_realtime' AND schemaname='public' AND tablename='load_cdc') THEN ALTER PUBLICATION supabase_realtime ADD TABLE public.load_cdc; END IF; END $$`,
	}
	for _, statement := range statements {
		if _, err := r.db.Exec(ctx, statement); err != nil {
			return fmt.Errorf("prepare tenant database: %w", err)
		}
	}
	return nil
}

func (r *runner) request(ctx context.Context, method, endpoint, token string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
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
	if body != nil {
		req.Header.Set("content-type", "application/json")
	}
	if token != "" {
		req.Header.Set("authorization", "Bearer "+token)
	}
	response, err := r.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	return response.StatusCode, raw, err
}

func waitHTTP(ctx context.Context, endpoint string) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		response, err := http.DefaultClient.Do(req)
		if err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for %s: %w", endpoint, ctx.Err())
		case <-ticker.C:
		}
	}
}

func signToken(secret, role, sub string, lifetime time.Duration) string {
	now := time.Now()
	token, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"role": role, "sub": sub, "iat": now.Unix(), "exp": now.Add(lifetime).Unix(),
	}).SignedString([]byte(secret))
	return token
}

func tenantEndpoint(base, tenant string) string {
	u, err := url.Parse(base)
	if err != nil {
		return base
	}
	host := u.Hostname()
	port := u.Port()
	if host == "localhost" || host == "127.0.0.1" {
		host = tenant + ".localhost"
	} else if !strings.HasPrefix(host, tenant+".") {
		host = tenant + "." + host
	}
	u.Host = host
	if port != "" {
		u.Host += ":" + port
	}
	return u.String()
}
