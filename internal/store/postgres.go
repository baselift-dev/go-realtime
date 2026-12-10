package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/supabase-community/go-realtime/internal/pgconfig"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

type Postgres struct {
	pool     *pgxpool.Pool
	readPool *pgxpool.Pool
	schema   string
	crypto   nativeCrypto
}

func NewPostgres(ctx context.Context, databaseURL, schema, encryptionKey, afterConnectQuery, ipVersion string) (*Postgres, error) {
	return NewPostgresWithReplica(ctx, databaseURL, "", schema, encryptionKey, afterConnectQuery, ipVersion, 5, 5)
}

func NewPostgresWithReplica(ctx context.Context, databaseURL, replicaURL, schema, encryptionKey, afterConnectQuery, ipVersion string, poolSize, replicaPoolSize int) (*Postgres, error) {
	if !validIdentifier(schema) {
		return nil, fmt.Errorf("invalid DB_SCHEMA %q", schema)
	}
	pool, err := newPool(ctx, databaseURL, afterConnectQuery, ipVersion, poolSize, "")
	if err != nil {
		return nil, err
	}
	p := &Postgres{pool: pool, schema: schema, crypto: newNativeCrypto(encryptionKey)}
	if err = pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	if strings.TrimSpace(replicaURL) != "" {
		p.readPool, err = newPool(ctx, replicaURL, afterConnectQuery, ipVersion, replicaPoolSize, "supabase_mt_realtime_ro")
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("control replica connection: %w", err)
		}
		if err = p.readPool.Ping(ctx); err != nil {
			p.readPool.Close()
			pool.Close()
			return nil, fmt.Errorf("control replica connection: %w", err)
		}
	}
	return p, nil
}

func newPool(ctx context.Context, databaseURL, afterConnectQuery, ipVersion string, maxConnections int, applicationName string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	if err = pgconfig.ForceIPVersion(cfg, ipVersion); err != nil {
		return nil, err
	}
	if maxConnections < 1 {
		return nil, fmt.Errorf("control database pool size must be positive")
	}
	cfg.MaxConns = int32(maxConnections)
	if applicationName != "" {
		cfg.ConnConfig.RuntimeParams["application_name"] = applicationName
	}
	if strings.TrimSpace(afterConnectQuery) != "" {
		cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			_, err := conn.Exec(ctx, afterConnectQuery)
			return err
		}
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

func validIdentifier(v string) bool {
	if v == "" {
		return false
	}
	for i, r := range v {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || i > 0 && r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

func (p *Postgres) table(name string) string { return pgx.Identifier{p.schema, name}.Sanitize() }

func (p *Postgres) Migrate(ctx context.Context) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("control migration transaction: %w", err)
	}
	defer tx.Rollback(context.Background())
	// CREATE TABLE IF NOT EXISTS can still race while PostgreSQL creates the
	// table's implicit composite type. Serialize startup migrations per schema
	// across Realtime processes and make the full bootstrap atomic.
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 701))`, p.schema); err != nil {
		return fmt.Errorf("control migration lock: %w", err)
	}
	statements := []string{
		fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s`, pgx.Identifier{p.schema}.Sanitize()),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
id uuid PRIMARY KEY, name text, external_id text NOT NULL UNIQUE, jwt_secret text, jwt_jwks jsonb,
postgres_cdc_default text NOT NULL DEFAULT 'postgres_cdc_rls', max_concurrent_users integer NOT NULL DEFAULT 200,
max_events_per_second integer NOT NULL DEFAULT 100, max_presence_events_per_second integer NOT NULL DEFAULT 1000,
max_payload_size_in_kb integer NOT NULL DEFAULT 3000, max_bytes_per_second integer NOT NULL DEFAULT 100000,
max_channels_per_client integer NOT NULL DEFAULT 100, max_joins_per_second integer NOT NULL DEFAULT 100,
suspend boolean NOT NULL DEFAULT false, private_only boolean NOT NULL DEFAULT false, migrations_ran integer NOT NULL DEFAULT 0,
broadcast_adapter text NOT NULL DEFAULT 'gen_rpc', max_client_presence_events_per_window integer,
client_presence_window_ms integer, presence_enabled boolean NOT NULL DEFAULT false,
feature_flags jsonb NOT NULL DEFAULT '{}'::jsonb, inserted_at timestamp without time zone NOT NULL DEFAULT now(),
updated_at timestamp without time zone NOT NULL DEFAULT now(),
CONSTRAINT jwt_secret_or_jwt_jwks_required CHECK (jwt_secret IS NOT NULL OR jwt_jwks IS NOT NULL))`, p.table("tenants")),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
id uuid PRIMARY KEY, type text NOT NULL, settings jsonb NOT NULL, tenant_external_id text NOT NULL REFERENCES %s(external_id) ON DELETE CASCADE,
inserted_at timestamp without time zone NOT NULL DEFAULT now(), updated_at timestamp without time zone NOT NULL DEFAULT now(),
UNIQUE(tenant_external_id, type))`, p.table("extensions"), p.table("tenants")),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
id uuid PRIMARY KEY, name text NOT NULL UNIQUE, enabled boolean NOT NULL DEFAULT false,
inserted_at timestamp without time zone NOT NULL DEFAULT now(), updated_at timestamp without time zone NOT NULL DEFAULT now())`, p.table("feature_flags")),
	}
	for _, stmt := range statements {
		if _, err = tx.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("control migration: %w", err)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("control migration commit: %w", err)
	}
	return nil
}

func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }
func (p *Postgres) Close() {
	if p.readPool != nil {
		p.readPool.Close()
	}
	p.pool.Close()
}

func (p *Postgres) reader() *pgxpool.Pool {
	if p.readPool != nil {
		return p.readPool
	}
	return p.pool
}

func (p *Postgres) ReadOnlyQuery(ctx context.Context, query string, maxRows int) (QueryResult, error) {
	if maxRows < 1 || maxRows > 10_000 {
		return QueryResult{}, fmt.Errorf("invalid maximum row count")
	}
	tx, err := p.reader().BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return QueryResult{}, err
	}
	defer tx.Rollback(context.Background())
	rows, err := tx.Query(ctx, fmt.Sprintf(`SELECT * FROM (%s) AS _q LIMIT %d`, query, maxRows))
	if err != nil {
		return QueryResult{}, err
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	result := QueryResult{Columns: make([]string, len(fields)), Rows: make([][]any, 0)}
	for i, field := range fields {
		result.Columns[i] = field.Name
	}
	for rows.Next() {
		values, valueErr := rows.Values()
		if valueErr != nil {
			return QueryResult{}, valueErr
		}
		result.Rows = append(result.Rows, values)
	}
	if err = rows.Err(); err != nil {
		return QueryResult{}, err
	}
	return result, nil
}

func (p *Postgres) ListFeatureFlags(ctx context.Context) ([]FeatureFlag, error) {
	rows, err := p.reader().Query(ctx, `SELECT id::text,name,enabled,inserted_at,updated_at FROM `+p.table("feature_flags")+` ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	flags := []FeatureFlag{}
	for rows.Next() {
		var flag FeatureFlag
		if err := rows.Scan(&flag.ID, &flag.Name, &flag.Enabled, &flag.InsertedAt, &flag.UpdatedAt); err != nil {
			return nil, err
		}
		flags = append(flags, flag)
	}
	return flags, rows.Err()
}

func (p *Postgres) UpsertFeatureFlag(ctx context.Context, name string, enabled bool) (FeatureFlag, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return FeatureFlag{}, fmt.Errorf("feature flag name can't be blank")
	}
	var flag FeatureFlag
	err := p.pool.QueryRow(ctx, `INSERT INTO `+p.table("feature_flags")+`(id,name,enabled,inserted_at,updated_at)
		VALUES($1,$2,$3,now(),now())
		ON CONFLICT(name) DO UPDATE SET enabled=EXCLUDED.enabled,updated_at=now()
		RETURNING id::text,name,enabled,inserted_at,updated_at`, uuid.New(), name, enabled).
		Scan(&flag.ID, &flag.Name, &flag.Enabled, &flag.InsertedAt, &flag.UpdatedAt)
	return flag, err
}

func (p *Postgres) DeleteFeatureFlag(ctx context.Context, id string) error {
	if _, err := uuid.Parse(id); err != nil {
		return ErrNotFound
	}
	result, err := p.pool.Exec(ctx, `DELETE FROM `+p.table("feature_flags")+` WHERE id=$1`, id)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) List(ctx context.Context) ([]tenant.Tenant, error) {
	reader := p.reader()
	rows, err := reader.Query(ctx, `SELECT `+tenantColumns+` FROM `+p.table("tenants")+` ORDER BY inserted_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []tenant.Tenant{}
	for rows.Next() {
		t, err := p.scanTenant(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	// Finish consuming the tenant cursor before preloading extensions so a
	// replica pool of size one remains usable, matching native's configurable
	// DB_REPLICA_POOL_SIZE lower bound.
	for i := range out {
		if err = p.loadExtensions(ctx, reader, &out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (p *Postgres) Get(ctx context.Context, externalID string) (tenant.Tenant, error) {
	return p.getFrom(ctx, p.reader(), externalID)
}

func (p *Postgres) getFrom(ctx context.Context, pool *pgxpool.Pool, externalID string) (tenant.Tenant, error) {
	row := pool.QueryRow(ctx, `SELECT `+tenantColumns+` FROM `+p.table("tenants")+` WHERE external_id=$1`, externalID)
	t, err := p.scanTenant(row)
	if err == pgx.ErrNoRows {
		return tenant.Tenant{}, ErrNotFound
	}
	if err != nil {
		return tenant.Tenant{}, err
	}
	if err := p.loadExtensions(ctx, pool, &t); err != nil {
		return tenant.Tenant{}, err
	}
	return t, nil
}

const tenantColumns = `id::text,name,external_id,jwt_secret,jwt_jwks,postgres_cdc_default,
max_concurrent_users,max_events_per_second,max_presence_events_per_second,max_payload_size_in_kb,
max_bytes_per_second,max_channels_per_client,max_joins_per_second,suspend,private_only,migrations_ran,
broadcast_adapter,max_client_presence_events_per_window,client_presence_window_ms,presence_enabled,feature_flags,
inserted_at,updated_at`

type rowScanner interface{ Scan(...any) error }

func (p *Postgres) scanTenant(row rowScanner) (tenant.Tenant, error) {
	var t tenant.Tenant
	var secret *string
	var jwks, flags []byte
	err := row.Scan(&t.ID, &t.Name, &t.ExternalID, &secret, &jwks, &t.PostgresCDCDefault,
		&t.MaxConcurrentUsers, &t.MaxEventsPerSecond, &t.MaxPresenceEventsPerSecond, &t.MaxPayloadSizeInKB,
		&t.MaxBytesPerSecond, &t.MaxChannelsPerClient, &t.MaxJoinsPerSecond, &t.Suspend, &t.PrivateOnly,
		&t.MigrationsRan, &t.BroadcastAdapter, &t.MaxClientPresenceEventsPerWindow, &t.ClientPresenceWindowMS,
		&t.PresenceEnabled, &flags, &t.InsertedAt, &t.UpdatedAt)
	if err != nil {
		return t, err
	}
	if secret != nil {
		plain, err := p.crypto.decrypt(*secret)
		if err != nil {
			return t, fmt.Errorf("decrypt jwt secret for tenant %s: %w", t.ExternalID, err)
		}
		t.JWTSecret = &plain
	}
	_ = json.Unmarshal(jwks, &t.JWTJWKS)
	_ = json.Unmarshal(flags, &t.FeatureFlags)
	return t, nil
}

func (p *Postgres) loadExtensions(ctx context.Context, pool *pgxpool.Pool, t *tenant.Tenant) error {
	rows, err := pool.Query(ctx, `SELECT id::text,type,settings,tenant_external_id,inserted_at,updated_at FROM `+p.table("extensions")+` WHERE tenant_external_id=$1 ORDER BY inserted_at`, t.ExternalID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var e tenant.Extension
		var raw []byte
		if err := rows.Scan(&e.ID, &e.Type, &raw, &e.TenantExternalID, &e.InsertedAt, &e.UpdatedAt); err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &e.Settings); err != nil {
			return err
		}
		if err := p.decryptSettings(e.Settings); err != nil {
			return err
		}
		t.Extensions = append(t.Extensions, e)
	}
	return rows.Err()
}

func (p *Postgres) Upsert(ctx context.Context, externalID string, in tenant.Upsert) (tenant.Tenant, bool, error) {
	if externalID == "" {
		externalID = in.ExternalID
	}
	if externalID == "" {
		return tenant.Tenant{}, false, fmt.Errorf("external_id can't be blank")
	}
	if in.JWTSecret == nil && in.JWTJWKS == nil {
		if existing, err := p.getFrom(ctx, p.pool, externalID); err == nil {
			in.JWTSecret, in.JWTJWKS = existing.JWTSecret, existing.JWTJWKS
		} else {
			return tenant.Tenant{}, false, fmt.Errorf("either jwt_secret or jwt_jwks must be provided")
		}
	}
	var encrypted *string
	if in.JWTSecret != nil {
		v, err := p.crypto.encrypt(*in.JWTSecret)
		if err != nil {
			return tenant.Tenant{}, false, err
		}
		encrypted = &v
	}
	jwks, _ := json.Marshal(in.JWTJWKS)
	flags, _ := json.Marshal(in.FeatureFlags)
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return tenant.Tenant{}, false, err
	}
	defer tx.Rollback(ctx)
	var created bool
	err = tx.QueryRow(ctx, fmt.Sprintf(`INSERT INTO %s
(id,name,external_id,jwt_secret,jwt_jwks,postgres_cdc_default,max_concurrent_users,max_events_per_second,
max_presence_events_per_second,max_payload_size_in_kb,max_bytes_per_second,max_channels_per_client,max_joins_per_second,
suspend,private_only,broadcast_adapter,max_client_presence_events_per_window,client_presence_window_ms,presence_enabled,feature_flags,
inserted_at,updated_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,now(),now())
ON CONFLICT(external_id) DO UPDATE SET name=COALESCE(EXCLUDED.name,%s.name),jwt_secret=COALESCE(EXCLUDED.jwt_secret,%s.jwt_secret),
jwt_jwks=COALESCE(EXCLUDED.jwt_jwks,%s.jwt_jwks),postgres_cdc_default=COALESCE(EXCLUDED.postgres_cdc_default,%s.postgres_cdc_default),
max_concurrent_users=EXCLUDED.max_concurrent_users,max_events_per_second=EXCLUDED.max_events_per_second,
max_presence_events_per_second=EXCLUDED.max_presence_events_per_second,max_payload_size_in_kb=EXCLUDED.max_payload_size_in_kb,
max_bytes_per_second=EXCLUDED.max_bytes_per_second,max_channels_per_client=EXCLUDED.max_channels_per_client,
max_joins_per_second=EXCLUDED.max_joins_per_second,suspend=EXCLUDED.suspend,private_only=EXCLUDED.private_only,
broadcast_adapter=EXCLUDED.broadcast_adapter,max_client_presence_events_per_window=EXCLUDED.max_client_presence_events_per_window,
client_presence_window_ms=EXCLUDED.client_presence_window_ms,presence_enabled=EXCLUDED.presence_enabled,
feature_flags=COALESCE(EXCLUDED.feature_flags,%s.feature_flags),updated_at=now()
RETURNING (xmax = 0)`, p.table("tenants"), p.table("tenants"), p.table("tenants"), p.table("tenants"), p.table("tenants"), p.table("tenants")),
		uuid.New(), value(in.Name), externalID, encrypted, nullableJSON(jwks, in.JWTJWKS != nil), value(in.PostgresCDCDefault),
		value(in.MaxConcurrentUsers), value(in.MaxEventsPerSecond), value(in.MaxPresenceEventsPerSecond), value(in.MaxPayloadSizeInKB),
		value(in.MaxBytesPerSecond), value(in.MaxChannelsPerClient), value(in.MaxJoinsPerSecond), value(in.Suspend), value(in.PrivateOnly),
		value(in.BroadcastAdapter), value(in.MaxClientPresenceEventsPerWindow), value(in.ClientPresenceWindowMS), value(in.PresenceEnabled),
		nullableJSON(flags, in.FeatureFlags != nil)).Scan(&created)
	if err != nil {
		return tenant.Tenant{}, false, err
	}
	if in.Extensions != nil {
		if _, err := tx.Exec(ctx, `DELETE FROM `+p.table("extensions")+` WHERE tenant_external_id=$1`, externalID); err != nil {
			return tenant.Tenant{}, false, err
		}
		for _, ext := range *in.Extensions {
			if ext.Type == "postgres" {
				ext.Type = "postgres_cdc_rls"
			}
			settings := cloneMap(ext.Settings)
			applyPostgresDefaults(settings)
			if err := p.encryptSettings(settings); err != nil {
				return tenant.Tenant{}, false, err
			}
			raw, _ := json.Marshal(settings)
			if _, err := tx.Exec(ctx, `INSERT INTO `+p.table("extensions")+`(id,type,settings,tenant_external_id,inserted_at,updated_at) VALUES($1,$2,$3,$4,now(),now())`, uuid.New(), ext.Type, raw, externalID); err != nil {
				return tenant.Tenant{}, false, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return tenant.Tenant{}, false, err
	}
	t, err := p.getFrom(ctx, p.pool, externalID)
	return t, created, err
}

func (p *Postgres) UpdateMigrationsRan(ctx context.Context, externalID string, count int) error {
	command, err := p.pool.Exec(ctx, `UPDATE `+p.table("tenants")+` SET migrations_ran=$2, updated_at=now() WHERE external_id=$1`, externalID, count)
	if err != nil {
		return err
	}
	if command.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func value[T any](v *T) any {
	if v == nil {
		return nil
	}
	return *v
}

func nullableJSON(raw []byte, ok bool) any {
	if !ok {
		return nil
	}
	return raw
}

func cloneMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func applyPostgresDefaults(s map[string]any) {
	defaults := map[string]any{"poll_interval_ms": float64(100), "poll_max_changes": float64(100), "poll_max_record_bytes": float64(1_048_576), "publication": "supabase_realtime", "slot_name": "supabase_realtime_replication_slot"}
	for k, v := range defaults {
		if _, ok := s[k]; !ok {
			s[k] = v
		}
	}
}

func (p *Postgres) encryptSettings(s map[string]any) error {
	for _, key := range []string{"db_host", "db_port", "db_name", "db_user", "db_password", "db_user_realtime", "db_pass_realtime"} {
		if v, ok := s[key].(string); ok && v != "" {
			enc, err := p.crypto.encrypt(v)
			if err != nil {
				return err
			}
			s[key] = enc
		}
	}
	return nil
}

func (p *Postgres) decryptSettings(s map[string]any) error {
	for _, key := range []string{"db_host", "db_port", "db_name", "db_user", "db_password", "db_user_realtime", "db_pass_realtime"} {
		if v, ok := s[key].(string); ok && v != "" {
			plain, err := p.crypto.decrypt(v)
			if err != nil {
				return fmt.Errorf("decrypt extension %s: %w", key, err)
			}
			s[key] = plain
		}
	}
	return nil
}

func (p *Postgres) Delete(ctx context.Context, externalID string) error {
	result, err := p.pool.Exec(ctx, `DELETE FROM `+p.table("tenants")+` WHERE external_id=$1`, externalID)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return nil
	}
	return nil
}

func stringSetting(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return strings.TrimSpace(v)
}
