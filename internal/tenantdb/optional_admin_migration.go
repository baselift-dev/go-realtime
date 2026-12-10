package tenantdb

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const optionalAdminMigrationSQL = `
DO $$
BEGIN
  ALTER ROLE supabase_realtime_admin WITH NOINHERIT CREATEROLE LOGIN REPLICATION;
  ALTER ROLE supabase_realtime_admin SET search_path = public, extensions, realtime;
  GRANT CREATE ON DATABASE postgres TO supabase_realtime_admin;
  IF current_setting('server_version_num')::int >= 150000 THEN
    EXECUTE 'GRANT SET ON PARAMETER log_min_messages TO supabase_realtime_admin';
  END IF;
  GRANT anon, authenticated, service_role TO supabase_realtime_admin;
  GRANT CREATE, USAGE ON SCHEMA public TO supabase_realtime_admin;
  GRANT USAGE ON SCHEMA extensions TO supabase_realtime_admin;
  GRANT USAGE ON SCHEMA auth TO supabase_realtime_admin;
  GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA auth TO supabase_realtime_admin;
  GRANT USAGE ON SCHEMA realtime TO postgres, anon, authenticated, service_role;
  GRANT ALL ON SCHEMA realtime TO supabase_realtime_admin WITH GRANT OPTION;
END $$;

ALTER TABLE realtime.messages OWNER TO supabase_realtime_admin;
ALTER TABLE realtime.subscription OWNER TO supabase_realtime_admin;
ALTER TYPE realtime.action OWNER TO supabase_realtime_admin;
ALTER TYPE realtime.equality_op OWNER TO supabase_realtime_admin;
ALTER TYPE realtime.user_defined_filter OWNER TO supabase_realtime_admin;
ALTER TYPE realtime.wal_column OWNER TO supabase_realtime_admin;
ALTER TYPE realtime.wal_rls OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.apply_rls(jsonb, integer) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.broadcast_changes(text, text, text, text, text, record, record, text) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.build_prepared_statement_sql(text, regclass, realtime.wal_column[]) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.cast(text, regtype) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.check_equality_op(realtime.equality_op, regtype, text, text) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.check_equality_op(realtime.equality_op, regtype, text, text, boolean) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.is_visible_through_filters(realtime.wal_column[], realtime.user_defined_filter[]) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.list_changes(name, name, integer, integer) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.quote_wal2json(regclass) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.send(jsonb, text, text, boolean) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.send_binary(bytea, text, text, boolean) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.subscription_check_filters() OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.to_regrole(text) OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.topic() OWNER TO supabase_realtime_admin;
ALTER FUNCTION realtime.wal2json_escape_identifier(text) OWNER TO supabase_realtime_admin;

DO $$
BEGIN
  IF current_setting('supautils.policy_grants', true) LIKE '%realtime.subscription%' THEN
    REVOKE supabase_realtime_admin FROM postgres;
  ELSE
    GRANT supabase_realtime_admin TO postgres;
  END IF;
END $$;

REVOKE CREATE ON SCHEMA realtime FROM postgres;
REVOKE ALL ON realtime.schema_migrations FROM anon, authenticated, service_role, postgres;
GRANT USAGE ON SCHEMA realtime TO postgres WITH GRANT OPTION;
`

func applyOptionalAdminMigration(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Conn().Exec(ctx, optionalAdminMigrationSQL, pgx.QueryExecModeSimpleProtocol); err != nil {
		return fmt.Errorf("tenant optional supabase_realtime_admin migration: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO realtime.schema_migrations(version, inserted_at)
VALUES ($1, timezone('utc', now())) ON CONFLICT (version) DO NOTHING`, optionalAdminMigrationVersion); err != nil {
		return fmt.Errorf("record optional supabase_realtime_admin migration: %w", err)
	}
	return nil
}

func alignMessageOwners(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `ALTER TABLE realtime.messages OWNER TO supabase_realtime_admin`); err != nil {
		return fmt.Errorf("align realtime.messages owner: %w", err)
	}
	rows, err := tx.Query(ctx, `SELECT child.relname
FROM pg_inherits
JOIN pg_class parent ON pg_inherits.inhparent=parent.oid
JOIN pg_class child ON pg_inherits.inhrelid=child.oid
JOIN pg_namespace namespace ON namespace.oid=child.relnamespace
WHERE parent.oid='realtime.messages'::regclass AND namespace.nspname='realtime'`)
	if err != nil {
		return err
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, name := range names {
		if _, err := tx.Exec(ctx, `ALTER TABLE `+pgx.Identifier{"realtime", name}.Sanitize()+` OWNER TO supabase_realtime_admin`); err != nil {
			return fmt.Errorf("align realtime partition %s owner: %w", name, err)
		}
	}
	return nil
}
