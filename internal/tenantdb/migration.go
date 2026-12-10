package tenantdb

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

const optionalAdminMigrationVersion int64 = 20260606120000

// Migrate prepares a tenant database and returns the native migration count
// represented by its schema. Existing native schemas are inspected before the
// runtime role receives the same rolling partition maintenance that native
// Realtime runs on connect. Unknown/newer schemas are rejected instead of being
// rewritten.
func (m *Manager) Migrate(ctx context.Context, t tenant.Tenant, enableRealtimeAdmin bool) (int, error) {
	migrationURL, err := primaryDSN(t)
	if err != nil {
		return 0, err
	}
	cfg, err := pgxpool.ParseConfig(migrationURL)
	if err != nil {
		return 0, err
	}
	cfg.MaxConns = 1
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return 0, err
	}
	defer p.Close()
	if err = p.Ping(ctx); err != nil {
		return 0, fmt.Errorf("tenant migration connection: %w", err)
	}

	tx, err := p.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('supabase_realtime_tenant_migrations'))`); err != nil {
		return 0, fmt.Errorf("tenant migration lock: %w", err)
	}

	kind, hasMigrationTable, objectCount, err := inspectTenantSchema(ctx, tx)
	if err != nil {
		return 0, err
	}
	count := 0
	fresh := false
	legacy := false
	switch kind {
	case "":
		if objectCount != 0 {
			return 0, fmt.Errorf("tenant migration: realtime schema has %d objects but no messages table; refusing to rewrite an unknown schema", objectCount)
		}
		if _, err = tx.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pgcrypto`); err != nil {
			return 0, fmt.Errorf("tenant migration pgcrypto: %w", err)
		}
		if _, err = tx.Conn().Exec(ctx, nativeTenantSchema, pgx.QueryExecModeSimpleProtocol); err != nil {
			return 0, fmt.Errorf("tenant native schema snapshot: %w", err)
		}
		if err = insertNativeMigrationVersions(ctx, tx); err != nil {
			return 0, err
		}
		count = nativeMigrationCount
		fresh = true
	case "p":
		if !hasMigrationTable {
			return 0, fmt.Errorf("tenant migration: partitioned realtime.messages has no realtime.schema_migrations; refusing to mutate an unknown schema")
		}
		count, err = validateNativeMigrationVersions(ctx, tx)
		if err != nil {
			return 0, err
		}
	case "r":
		if hasMigrationTable {
			return 0, fmt.Errorf("tenant migration: native schema predates partitioned realtime.messages; upgrade it with the pinned native Realtime migrator first")
		}
		// Releases of this Go rewrite before the native schema snapshot created a
		// regular messages table. Keep that data and its RLS policies intact. The
		// control-plane migration counter intentionally stays zero so a native
		// runtime can never mistake this legacy shape for all 76 native migrations.
		// Its objects are owned by the runtime role, so maintenance runs after this
		// management-role inspection transaction commits.
		legacy = true
	default:
		return 0, fmt.Errorf("tenant migration: unsupported realtime.messages relkind %q", kind)
	}

	if kind == "p" || kind == "" {
		// A fresh snapshot has no physical partitions. Create and align those while
		// the migration role still owns the freshly installed objects. Existing
		// schemas are maintained below through db_user_realtime, just like native
		// Realtime, and are never unconditionally re-owned on every tenant update.
		if fresh {
			if err = ensureMessagePartitions(ctx, tx, time.Now().UTC()); err != nil {
				return 0, err
			}
		}
		optionalApplied := count == nativeMigrationCount+1
		if fresh && !optionalApplied {
			if err = grantNativeSchemaAccess(ctx, tx); err != nil {
				return 0, fmt.Errorf("tenant schema grants: %w", err)
			}
		}
		if enableRealtimeAdmin && !optionalApplied {
			if err = applyOptionalAdminMigration(ctx, tx); err != nil {
				return 0, err
			}
			count++
			optionalApplied = true
		}
		if fresh {
			if err = alignMessageOwners(ctx, tx); err != nil {
				return 0, err
			}
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("tenant migration commit: %w", err)
	}
	if legacy {
		if err = m.maintainLegacyGoSchema(ctx, t); err != nil {
			return 0, err
		}
	} else if err = m.Maintain(ctx, t, time.Now().UTC()); err != nil {
		return 0, err
	}
	if err = ensurePublication(ctx, t); err != nil {
		return 0, err
	}
	return count, nil
}

// MigrationsReady inspects only tenants whose control-plane counter does not
// already prove the pinned native baseline. This preserves the legacy Go
// schema's deliberate zero counter while allowing health checks to distinguish
// it from a genuinely unmigrated tenant without retaining a runtime pool.
func (m *Manager) MigrationsReady(ctx context.Context, t tenant.Tenant) (bool, error) {
	if _, ok := t.PostgresSettings(); !ok || t.MigrationsRan >= nativeMigrationCount {
		return true, nil
	}
	dsn, err := primaryDSN(t)
	if err != nil {
		return false, err
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return false, err
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	kind, hasMigrations, _, err := inspectTenantSchema(ctx, tx)
	if err != nil {
		return false, err
	}
	switch kind {
	case "r":
		return !hasMigrations, nil
	case "p":
		if !hasMigrations {
			return false, nil
		}
		_, err = validateNativeMigrationVersions(ctx, tx)
		return err == nil, err
	default:
		return false, nil
	}
}

func (m *Manager) maintainLegacyGoSchema(ctx context.Context, t tenant.Tenant) error {
	p, err := newPool(ctx, t, 1)
	if err != nil {
		return err
	}
	defer p.Close()
	tx, err := p.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('supabase_realtime_tenant_migrations'))`); err != nil {
		return err
	}
	if err = ensureLegacyGoSchema(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func inspectTenantSchema(ctx context.Context, tx pgx.Tx) (kind string, hasMigrations bool, objectCount int, err error) {
	err = tx.QueryRow(ctx, `
SELECT
  COALESCE((SELECT c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='realtime' AND c.relname='messages'), ''),
  to_regclass('realtime.schema_migrations') IS NOT NULL,
  COALESCE((SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='realtime' AND c.relkind IN ('r','p','S','v','m')), 0)`).Scan(&kind, &hasMigrations, &objectCount)
	if err != nil {
		err = fmt.Errorf("tenant schema inspection: %w", err)
	}
	return
}

func insertNativeMigrationVersions(ctx context.Context, tx pgx.Tx) error {
	versions := nativeMigrationVersions[:]
	if _, err := tx.Exec(ctx, `INSERT INTO realtime.schema_migrations(version, inserted_at)
SELECT version, timezone('utc', now()) FROM unnest($1::bigint[]) AS version
ON CONFLICT (version) DO NOTHING`, versions); err != nil {
		return fmt.Errorf("record native tenant migrations: %w", err)
	}
	return nil
}

func validateNativeMigrationVersions(ctx context.Context, tx pgx.Tx) (int, error) {
	rows, err := tx.Query(ctx, `SELECT version FROM realtime.schema_migrations ORDER BY version`)
	if err != nil {
		return 0, fmt.Errorf("read native tenant migrations: %w", err)
	}
	defer rows.Close()
	want := make(map[int64]struct{}, len(nativeMigrationVersions)+1)
	for _, version := range nativeMigrationVersions {
		want[version] = struct{}{}
	}
	want[optionalAdminMigrationVersion] = struct{}{}
	seen := make(map[int64]struct{}, len(want))
	count := 0
	for rows.Next() {
		var version int64
		if err := rows.Scan(&version); err != nil {
			return 0, err
		}
		if _, ok := want[version]; !ok {
			return 0, fmt.Errorf("tenant migration: schema contains unsupported native migration version %d (baseline v2.111.1)", version)
		}
		seen[version] = struct{}{}
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, version := range nativeMigrationVersions {
		if _, ok := seen[version]; !ok {
			return 0, fmt.Errorf("tenant migration: native schema is incomplete (missing migration %d); run the pinned native migrator first", version)
		}
	}
	return count, nil
}

func ensureMessagePartitions(ctx context.Context, tx pgx.Tx, now time.Time) error {
	today := now.UTC().Truncate(24 * time.Hour)
	for offset := -1; offset <= 3; offset++ {
		start := today.AddDate(0, 0, offset)
		end := start.AddDate(0, 0, 1)
		name := fmt.Sprintf("messages_%04d_%02d_%02d", start.Year(), start.Month(), start.Day())
		query := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s PARTITION OF realtime.messages FOR VALUES FROM (%s) TO (%s)`,
			pgx.Identifier{"realtime", name}.Sanitize(), quoteLiteral(start.Format("2006-01-02")), quoteLiteral(end.Format("2006-01-02")))
		if _, err := tx.Exec(ctx, query); err != nil {
			return fmt.Errorf("create realtime.messages partition %s: %w", name, err)
		}
	}
	return nil
}

// Maintain mirrors the native tenant janitor contract for a schema that has
// already reached the pinned migration set: keep yesterday through three days
// ahead and drop daily partitions older than 72 hours.
func (m *Manager) Maintain(ctx context.Context, t tenant.Tenant, now time.Time) error {
	p, err := newPool(ctx, t, 1)
	if err != nil {
		return err
	}
	defer p.Close()
	tx, err := p.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('supabase_realtime_tenant_migrations'))`); err != nil {
		return err
	}
	kind, hasMigrations, _, err := inspectTenantSchema(ctx, tx)
	if err != nil {
		return err
	}
	if kind != "p" || !hasMigrations {
		return fmt.Errorf("tenant maintenance requires a native-compatible partitioned schema")
	}
	if _, err = validateNativeMigrationVersions(ctx, tx); err != nil {
		return err
	}
	if err = dropExpiredMessagePartitions(ctx, tx, now); err != nil {
		return err
	}
	if err = ensureMessagePartitions(ctx, tx, now); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func dropExpiredMessagePartitions(ctx context.Context, tx pgx.Tx, now time.Time) error {
	cutoff := now.UTC().Add(-72 * time.Hour).Truncate(24 * time.Hour)
	rows, err := tx.Query(ctx, `SELECT child.relname
FROM pg_inherits
JOIN pg_class parent ON pg_inherits.inhparent=parent.oid
JOIN pg_class child ON pg_inherits.inhrelid=child.oid
JOIN pg_namespace namespace ON namespace.oid=child.relnamespace
WHERE parent.oid='realtime.messages'::regclass AND namespace.nspname='realtime'`)
	if err != nil {
		return err
	}
	var expired []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		date, err := time.Parse("messages_2006_01_02", name)
		if err != nil {
			continue
		}
		if date.Before(cutoff) {
			expired = append(expired, name)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, name := range expired {
		if _, err := tx.Exec(ctx, `DROP TABLE IF EXISTS `+pgx.Identifier{"realtime", name}.Sanitize()); err != nil {
			return fmt.Errorf("drop expired realtime.messages partition %s: %w", name, err)
		}
	}
	return nil
}

func grantNativeSchemaAccess(ctx context.Context, tx pgx.Tx) error {
	roles := []string{"postgres", "dashboard_user", "anon", "authenticated", "service_role", "supabase_realtime_admin"}
	for _, role := range roles {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=$1)`, role).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			continue
		}
		ident := pgx.Identifier{role}.Sanitize()
		statements := []string{fmt.Sprintf(`GRANT USAGE ON SCHEMA realtime TO %s`, ident)}
		switch role {
		case "postgres", "dashboard_user", "supabase_realtime_admin":
			statements = append(statements,
				fmt.Sprintf(`GRANT CREATE ON SCHEMA realtime TO %s`, ident),
				fmt.Sprintf(`GRANT ALL ON ALL TABLES IN SCHEMA realtime TO %s`, ident),
				fmt.Sprintf(`GRANT ALL ON ALL SEQUENCES IN SCHEMA realtime TO %s`, ident),
				fmt.Sprintf(`GRANT ALL ON ALL FUNCTIONS IN SCHEMA realtime TO %s`, ident))
		default:
			statements = append(statements,
				fmt.Sprintf(`GRANT SELECT, INSERT, UPDATE ON realtime.messages TO %s`, ident),
				fmt.Sprintf(`GRANT SELECT ON realtime.schema_migrations, realtime.subscription TO %s`, ident),
				fmt.Sprintf(`GRANT USAGE ON SEQUENCE realtime.subscription_id_seq TO %s`, ident))
		}
		for _, statement := range statements {
			if _, err := tx.Exec(ctx, statement); err != nil {
				return fmt.Errorf("tenant schema grant for %s: %w", role, err)
			}
		}
	}
	return nil
}

func ensureLegacyGoSchema(ctx context.Context, tx pgx.Tx) error {
	statements := []string{
		`ALTER TABLE realtime.messages ENABLE ROW LEVEL SECURITY`,
		`CREATE OR REPLACE FUNCTION realtime.send(payload jsonb, event text, topic text, private boolean DEFAULT true) RETURNS void LANGUAGE plpgsql AS $$
BEGIN PERFORM set_config('realtime.topic', topic, true); INSERT INTO realtime.messages(payload,event,topic,private,extension) VALUES(payload,event,topic,private,'broadcast'); END; $$`,
		`CREATE OR REPLACE FUNCTION realtime.send_binary(payload bytea, event text, topic text, private boolean DEFAULT true) RETURNS void LANGUAGE plpgsql AS $$
BEGIN PERFORM set_config('realtime.topic', topic, true); INSERT INTO realtime.messages(binary_payload,event,topic,private,extension) VALUES(payload,event,topic,private,'broadcast'); END; $$`,
	}
	for _, statement := range statements {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return fmt.Errorf("legacy Go tenant schema: %w", err)
		}
	}
	return nil
}

func ensurePublication(ctx context.Context, t tenant.Tenant) error {
	publication := "supabase_realtime"
	if settings, ok := t.PostgresSettings(); ok {
		if value, ok := settings["publication"].(string); ok && value != "" {
			publication = value
		}
	}
	if !safeIdent(publication) {
		return fmt.Errorf("invalid publication name")
	}
	primaryURL, err := primaryDSN(t)
	if err != nil {
		return err
	}
	primary, err := pgxpool.New(ctx, primaryURL)
	if err != nil {
		return err
	}
	defer primary.Close()
	if _, err = primary.Exec(ctx, fmt.Sprintf(`DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname=%s) THEN CREATE PUBLICATION %s; END IF; END $$`, quoteLiteral(publication), pgx.Identifier{publication}.Sanitize())); err != nil {
		return err
	}
	const messagePublication = "supabase_realtime_messages_publication"
	if _, err = primary.Exec(ctx, fmt.Sprintf(`DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname=%s) THEN CREATE PUBLICATION %s; END IF; END $$`, quoteLiteral(messagePublication), pgx.Identifier{messagePublication}.Sanitize())); err != nil {
		return err
	}
	var published bool
	err = primary.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM pg_publication_rel pr
		JOIN pg_publication p ON p.oid=pr.prpubid
		JOIN pg_class c ON c.oid=pr.prrelid
		JOIN pg_namespace n ON n.oid=c.relnamespace
		WHERE p.pubname=$1 AND n.nspname='realtime' AND c.relname='messages')`, messagePublication).Scan(&published)
	if err != nil {
		return err
	}
	if !published {
		if _, err = primary.Exec(ctx, fmt.Sprintf(`ALTER PUBLICATION %s ADD TABLE realtime.messages`, pgx.Identifier{messagePublication}.Sanitize())); err != nil {
			return err
		}
	}
	return nil
}
