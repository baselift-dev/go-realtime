package tenantdb

import (
	"context"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/supabase-community/go-realtime/internal/auth"
	filterexpr "github.com/supabase-community/go-realtime/internal/filter"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

type Manager struct {
	mu            sync.Mutex
	pools         map[string]*pgxpool.Pool
	connecting    map[string]*poolAttempt
	poolFactory   func(context.Context, tenant.Tenant) (*pgxpool.Pool, error)
	authMu        sync.Mutex
	authErrors    map[string]*rollingErrorWindow
	connectMu     sync.Mutex
	connectErrors map[string]*rollingErrorWindow
}

type poolAttempt struct {
	done chan struct{}
	pool *pgxpool.Pool
	err  error
}

const (
	authorizationErrorTick       = time.Second
	authorizationErrorMaxBuckets = 30
	connectErrorMaxBuckets       = 5
	connectErrorLimit            = 3
)

type rollingErrorWindow struct {
	lastTick time.Time
	current  int
	buckets  []int
}

type Policies struct {
	BroadcastRead, BroadcastWrite bool
	PresenceRead, PresenceWrite   bool
}

type ChangeAccess struct {
	Visible      bool
	RLSEnabled   bool
	RLSRetried   bool
	RLSRecovered bool
	Selectable   map[string]bool
	PrimaryKey   map[string]bool
	Errors       []string
	ColumnTypes  map[string]string
	ArrayTypes   map[string]string
}

type ChangeSubscription struct {
	Event  string
	Schema string
	Table  string
	Filter string
	Select []string
}

type ChangeAuthorization struct {
	Schema, Table, Event string
	Record, OldRecord    map[string]any
	// Xid is the 64-bit id of the committing transaction, 0 when unknown.
	Xid uint64
}

type StoredMessage struct {
	ID      string
	Event   string
	Payload any
}

var (
	ErrAuthorizationRLSPolicy           = errors.New("RLS policy error")
	ErrAuthorizationQueryCanceled       = errors.New("authorization query canceled")
	ErrAuthorizationMissingPartition    = errors.New("messages partition missing")
	ErrAuthorizationPoolExhausted       = errors.New("authorization connection pool exhausted")
	ErrChangeNotYetVisible              = errors.New("committed change is not yet visible to RLS checks")
	ErrTenantDatabaseUnavailable        = errors.New("tenant database unavailable")
	ErrTenantDatabaseTooManyConnections = errors.New("tenant database has too many connections")
	ErrTenantConnectRateLimit           = errors.New("tenant database connect rate limit reached")
)

func NewManager() *Manager {
	return &Manager{
		pools:         map[string]*pgxpool.Pool{},
		connecting:    map[string]*poolAttempt{},
		poolFactory:   newTenantPool,
		authErrors:    map[string]*rollingErrorWindow{},
		connectErrors: map[string]*rollingErrorWindow{},
	}
}

func (m *Manager) Close() {
	m.mu.Lock()
	for _, p := range m.pools {
		p.Close()
	}
	m.pools = map[string]*pgxpool.Pool{}
	m.connecting = map[string]*poolAttempt{}
	m.mu.Unlock()
	m.authMu.Lock()
	m.authErrors = map[string]*rollingErrorWindow{}
	m.authMu.Unlock()
	m.connectMu.Lock()
	m.connectErrors = map[string]*rollingErrorWindow{}
	m.connectMu.Unlock()
}

func (m *Manager) Shutdown(tenantID string) {
	m.mu.Lock()
	if p := m.pools[tenantID]; p != nil {
		p.Close()
		delete(m.pools, tenantID)
	}
	m.mu.Unlock()
	m.authMu.Lock()
	delete(m.authErrors, tenantID)
	m.authMu.Unlock()
	m.connectMu.Lock()
	delete(m.connectErrors, tenantID)
	m.connectMu.Unlock()
}

func (m *Manager) Pool(ctx context.Context, t tenant.Tenant) (*pgxpool.Pool, error) {
	m.mu.Lock()
	if p := m.pools[t.ExternalID]; p != nil {
		m.mu.Unlock()
		return p, nil
	}
	if attempt := m.connecting[t.ExternalID]; attempt != nil {
		m.mu.Unlock()
		return waitPoolAttempt(ctx, attempt)
	}
	if !m.connectionAllowed(t.ExternalID, time.Now()) {
		m.mu.Unlock()
		return nil, ErrTenantConnectRateLimit
	}
	attempt := &poolAttempt{done: make(chan struct{})}
	m.connecting[t.ExternalID] = attempt
	m.mu.Unlock()

	p, err := m.poolFactory(ctx, t)
	if err != nil {
		m.recordConnectionError(t.ExternalID)
	}
	m.mu.Lock()
	if err == nil {
		if existing := m.pools[t.ExternalID]; existing != nil {
			p.Close()
			p = existing
		} else {
			m.pools[t.ExternalID] = p
		}
	}
	attempt.pool = p
	attempt.err = err
	delete(m.connecting, t.ExternalID)
	close(attempt.done)
	m.mu.Unlock()
	return p, err
}

func waitPoolAttempt(ctx context.Context, attempt *poolAttempt) (*pgxpool.Pool, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-attempt.done:
		return attempt.pool, attempt.err
	}
}

func newTenantPool(ctx context.Context, t tenant.Tenant) (*pgxpool.Pool, error) {
	dsn, err := DSN(t)
	if err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = tenantPoolSize(t)
	cfg.MinConns = 0
	cfg.MaxConnIdleTime = time.Minute
	cfg.ConnConfig.RuntimeParams["application_name"] = "realtime_connect"
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	ctxPing, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := p.Ping(ctxPing); err != nil {
		p.Close()
		return nil, err
	}
	var available int
	if err := p.QueryRow(ctxPing, `SELECT current_setting('max_connections')::int - count(*)::int
		FROM pg_stat_activity WHERE application_name != 'realtime_connect'`).Scan(&available); err != nil {
		p.Close()
		return nil, err
	}
	if required := tenantPoolRequirement(t); required >= available {
		p.Close()
		return nil, fmt.Errorf("%w: only %d available connections; at least %d are required", ErrTenantDatabaseTooManyConnections, available, required)
	}
	return p, nil
}

func newPool(ctx context.Context, t tenant.Tenant, maxConns int32) (*pgxpool.Pool, error) {
	dsn, err := DSN(t)
	if err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	cfg.MinConns = 0
	cfg.MaxConnIdleTime = time.Minute
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	ctxPing, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := p.Ping(ctxPing); err != nil {
		p.Close()
		return nil, err
	}
	return p, nil
}

func tenantPoolSize(t tenant.Tenant) int32 {
	settings, _ := t.PostgresSettings()
	return int32Setting(settings["db_pool"], 1)
}

func authorizationQueueTimeout(t tenant.Tenant) time.Duration {
	settings, _ := t.PostgresSettings()
	// DBConnection uses db_queue_target as its queue-delay target and drops
	// callers after the target has remained exceeded for an interval. pgxpool
	// has no equivalent adaptive queue, so use the doubled target as the bounded
	// checkout window that matches the native observable failure contract.
	target, ok := int64Setting(settings["db_queue_target"])
	maxTarget := int64((time.Duration(1<<63-1) / time.Millisecond) / 2)
	if !ok || target < 0 || target > maxTarget {
		target = 5_000
	}
	return 2 * time.Duration(target) * time.Millisecond
}

// Native reserves connection capacity for its tenant connection, subscription,
// health, janitor, migration, broadcast, RLS and slot-teardown workers before it
// starts the tenant. The two configurable pools plus eight fixed connections
// are multiplied by the pinned native 0.95 availability factor and rounded up.
func tenantPoolRequirement(t tenant.Tenant) int {
	settings, _ := t.PostgresSettings()
	dbPool := int(int32Setting(settings["db_pool"], 1))
	subsPool := int(int32Setting(settings["subs_pool_size"], 0))
	if subsPool == 0 {
		subsPool = int(int32Setting(settings["subcriber_pool_size"], 1))
	}
	total := dbPool + subsPool + 8
	return (total*95 + 99) / 100
}

func int32Setting(value any, fallback int32) int32 {
	parsed, ok := int64Setting(value)
	if !ok || parsed < 1 || parsed > 10_000 {
		return fallback
	}
	return int32(parsed)
}

func int64Setting(value any) (int64, bool) {
	var parsed int64
	switch value := value.(type) {
	case int:
		parsed = int64(value)
	case int32:
		parsed = int64(value)
	case int64:
		parsed = value
	case float64:
		if value != float64(int64(value)) {
			return 0, false
		}
		parsed = int64(value)
	case json.Number:
		var err error
		parsed, err = value.Int64()
		if err != nil {
			return 0, false
		}
	case string:
		var err error
		parsed, err = json.Number(value).Int64()
		if err != nil {
			return 0, false
		}
	default:
		return 0, false
	}
	return parsed, true
}

// Connected reports the state of an already-running tenant connection. It
// deliberately does not create a pool: native tenant health is observational
// and must not turn an idle tenant into a connected one.
func (m *Manager) Connected(ctx context.Context, tenantID string) bool {
	m.mu.Lock()
	p := m.pools[tenantID]
	m.mu.Unlock()
	return p != nil && p.Ping(ctx) == nil
}

func DSN(t tenant.Tenant) (string, error) {
	return dsn(t, true)
}

func primaryDSN(t tenant.Tenant) (string, error) { return dsn(t, false) }

func dsn(t tenant.Tenant, useRealtime bool) (string, error) {
	s, ok := t.PostgresSettings()
	if !ok {
		return "", fmt.Errorf("tenant has no postgres_cdc_rls extension")
	}
	get := func(k string) string { v, _ := s[k].(string); return v }
	host, port, name, user, pass := get("db_host"), get("db_port"), get("db_name"), get("db_user"), get("db_password")
	if realtimeUser, realtimePass := get("db_user_realtime"), get("db_pass_realtime"); useRealtime && realtimeUser != "" && realtimePass != "" {
		user, pass = realtimeUser, realtimePass
	}
	if host == "" || port == "" || name == "" || user == "" || pass == "" {
		return "", fmt.Errorf("tenant postgres extension is incomplete")
	}
	u := &url.URL{Scheme: "postgres", User: url.UserPassword(user, pass), Host: net.JoinHostPort(host, port), Path: "/" + name}
	q := u.Query()
	q.Set("sslmode", "disable")
	sslRequired, _ := s["ssl"].(bool)
	if enforced, ok := s["ssl_enforced"].(bool); ok {
		sslRequired = enforced
	}
	if sslRequired {
		q.Set("sslmode", "require")
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (m *Manager) Health(ctx context.Context, t tenant.Tenant) map[string]any {
	start := time.Now()
	p, err := m.Pool(ctx, t)
	if err != nil {
		return map[string]any{"healthy": false, "db_connected": false, "connected_cluster": 0, "region": "", "latency": time.Since(start).Milliseconds(), "error": err.Error()}
	}
	err = p.Ping(ctx)
	return map[string]any{"healthy": err == nil, "db_connected": err == nil, "connected_cluster": 1, "region": setting(t, "region"), "latency": time.Since(start).Milliseconds()}
}

func (m *Manager) Replay(ctx context.Context, t tenant.Tenant, topic string, since int64, limit int) ([]StoredMessage, error) {
	if since < 0 {
		return nil, fmt.Errorf("invalid replay timestamp")
	}
	if limit == 0 {
		limit = 25
	}
	if limit < 1 {
		limit = 1
	}
	if limit > 25 {
		limit = 25
	}
	if _, err := time.UnixMilli(since).UTC().MarshalText(); err != nil {
		return nil, fmt.Errorf("invalid replay timestamp")
	}
	p, err := m.Pool(ctx, t)
	if err != nil {
		return nil, err
	}
	rows, err := p.Query(ctx, `SELECT id::text, event, payload
		FROM realtime.messages
		WHERE topic=$1 AND private=true AND extension='broadcast'
		AND inserted_at >= $2 AND inserted_at < timezone('utc', now()) + interval '1 minute'
		ORDER BY inserted_at DESC LIMIT $3`, topic, time.UnixMilli(since).UTC(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	reversed := make([]StoredMessage, 0, limit)
	for rows.Next() {
		var item StoredMessage
		var raw []byte
		if err := rows.Scan(&item.ID, &item.Event, &raw); err != nil {
			return nil, err
		}
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &item.Payload)
		}
		reversed = append(reversed, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]StoredMessage, len(reversed))
	for i := range reversed {
		out[len(reversed)-1-i] = reversed[i]
	}
	return out, nil
}

func (m *Manager) Authorize(ctx context.Context, t tenant.Tenant, topic string, claims auth.Claims, headers map[string]string, checkPresence bool) (Policies, error) {
	p, err := m.Pool(ctx, t)
	if err != nil {
		return Policies{}, authorizationConnectionError(err)
	}
	if !m.authorizationAllowed(t, time.Now()) {
		return Policies{}, ErrAuthorizationPoolExhausted
	}
	conn, err := acquireAuthorizationConnection(ctx, p, t)
	if err != nil {
		if errors.Is(err, ErrAuthorizationPoolExhausted) {
			m.recordAuthorizationError(t.ExternalID)
		}
		return Policies{}, err
	}
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return Policies{}, classifyAuthorizationError(err)
	}
	defer tx.Rollback(ctx)
	ids := map[string]uuid.UUID{"broadcast": uuid.New(), "presence": uuid.New()}
	exts := []string{"broadcast"}
	if checkPresence {
		exts = append(exts, "presence")
	}
	for _, ext := range exts {
		_, err = tx.Exec(ctx, `INSERT INTO realtime.messages(id,topic,extension) VALUES($1,$2,$3)`, ids[ext], topic, ext)
		if err != nil {
			return Policies{}, classifyAuthorizationError(err)
		}
	}
	claimsJSON, _ := json.Marshal(claims)
	headersJSON, _ := json.Marshal(headers)
	role, _ := claims["role"].(string)
	sub, _ := claims["sub"].(string)
	_, err = tx.Exec(ctx, `SELECT set_config('role',$1,true),set_config('realtime.topic',$2,true),set_config('request.jwt.claims',$3,true),set_config('request.jwt.claim.sub',$4,true),set_config('request.jwt.claim.role',$1,true),set_config('request.headers',$5,true)`, role, topic, string(claimsJSON), sub, string(headersJSON))
	if err != nil {
		return Policies{}, classifyAuthorizationError(err)
	}
	rows, err := tx.Query(ctx, `SELECT id FROM realtime.messages WHERE topic=$1 AND id=ANY($2)`, topic, []uuid.UUID{ids["broadcast"], ids["presence"]})
	if err != nil {
		return Policies{}, classifyAuthorizationError(err)
	}
	read := map[uuid.UUID]bool{}
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return Policies{}, classifyAuthorizationError(err)
		}
		read[id] = true
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return Policies{}, classifyAuthorizationError(err)
	}
	rows.Close()
	pol := Policies{BroadcastRead: read[ids["broadcast"]], PresenceRead: read[ids["presence"]]}
	// Restart with the same local settings, then probe INSERT policies under a savepoint.
	if _, err = tx.Exec(ctx, `ROLLBACK AND CHAIN`); err != nil {
		return Policies{}, classifyAuthorizationError(err)
	}
	_, err = tx.Exec(ctx, `SELECT set_config('role',$1,true),set_config('realtime.topic',$2,true),set_config('request.jwt.claims',$3,true),set_config('request.jwt.claim.sub',$4,true),set_config('request.jwt.claim.role',$1,true),set_config('request.headers',$5,true)`, role, topic, string(claimsJSON), sub, string(headersJSON))
	if err != nil {
		return Policies{}, classifyAuthorizationError(err)
	}
	pol.BroadcastWrite, err = probeInsert(ctx, tx, topic, "broadcast")
	if err != nil {
		return Policies{}, err
	}
	if checkPresence {
		pol.PresenceWrite, err = probeInsert(ctx, tx, topic, "presence")
		if err != nil {
			return Policies{}, err
		}
	}
	return pol, nil
}

// AuthorizeWrite mirrors the native single-Broadcast authorization path. HTTP
// private Broadcast checks only the INSERT policy; it does not require a
// matching SELECT policy as a private channel join does.
func (m *Manager) AuthorizeWrite(ctx context.Context, t tenant.Tenant, topic string, claims auth.Claims, headers map[string]string, extension string) (bool, error) {
	p, err := m.Pool(ctx, t)
	if err != nil {
		return false, authorizationConnectionError(err)
	}
	if !m.authorizationAllowed(t, time.Now()) {
		return false, ErrAuthorizationPoolExhausted
	}
	conn, err := acquireAuthorizationConnection(ctx, p, t)
	if err != nil {
		if errors.Is(err, ErrAuthorizationPoolExhausted) {
			m.recordAuthorizationError(t.ExternalID)
		}
		return false, err
	}
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return false, classifyAuthorizationError(err)
	}
	defer tx.Rollback(ctx)
	claimsJSON, _ := json.Marshal(claims)
	headersJSON, _ := json.Marshal(headers)
	role, _ := claims["role"].(string)
	sub, _ := claims["sub"].(string)
	if _, err = tx.Exec(ctx, `SELECT set_config('role',$1,true),set_config('realtime.topic',$2,true),set_config('request.jwt.claims',$3,true),set_config('request.jwt.claim.sub',$4,true),set_config('request.jwt.claim.role',$1,true),set_config('request.headers',$5,true)`, role, topic, string(claimsJSON), sub, string(headersJSON)); err != nil {
		return false, classifyAuthorizationError(err)
	}
	return probeInsert(ctx, tx, topic, extension)
}

// AuthorizeChange mirrors the security-sensitive part of native
// realtime.apply_rls: column privileges are applied for every role, RLS is
// evaluated against the new row for INSERT/UPDATE, and DELETE under RLS only
// exposes primary-key columns.
func (m *Manager) AuthorizeChange(ctx context.Context, t tenant.Tenant, claims auth.Claims, headers map[string]string, schema, table, event string, record, oldRecord map[string]any) (ChangeAccess, error) {
	accesses, err := m.AuthorizeChanges(ctx, t, claims, headers, []ChangeAuthorization{{Schema: schema, Table: table, Event: event, Record: record, OldRecord: oldRecord}})
	if err != nil {
		return ChangeAccess{}, err
	}
	return accesses[0], nil
}

// AuthorizeChanges applies current catalog privileges and RLS for one
// subscriber while preserving input order; see AuthorizeChangesBatch.
func (m *Manager) AuthorizeChanges(ctx context.Context, t tenant.Tenant, claims auth.Claims, headers map[string]string, changes []ChangeAuthorization) ([]ChangeAccess, error) {
	wanted := make([]int, len(changes))
	for index := range changes {
		wanted[index] = index
	}
	result, err := m.AuthorizeChangesBatch(ctx, t, changes, []ChangeIdentity{{Claims: claims, Headers: headers}}, [][]int{wanted})
	if err != nil {
		return nil, err
	}
	return result[0], nil
}

// ValidateChangeSubscriptions performs the same important join-time checks as
// the native realtime.subscription trigger: publication membership, column
// privileges, PostgreSQL type coercion, operator support, regex syntax and the
// 100-value in-filter limit.
func (m *Manager) ValidateChangeSubscriptions(ctx context.Context, t tenant.Tenant, claims auth.Claims, subscriptions []ChangeSubscription) error {
	if len(subscriptions) == 0 {
		return nil
	}
	p, err := m.Pool(ctx, t)
	if err != nil {
		return err
	}
	publication := setting(t, "publication")
	if publication == "" {
		publication = "supabase_realtime"
	}
	role, _ := claims["role"].(string)
	for _, subscription := range subscriptions {
		if subscription.Schema == "" && subscription.Table == "" {
			return fmt.Errorf("no subscription params provided; provide at least a schema or table")
		}
		schema, table := subscription.Schema, subscription.Table
		if schema == "" {
			schema = "public"
		}
		if table == "" {
			table = "*"
		}
		if len(subscription.Select) > 0 && (schema == "*" || table == "*") {
			return fmt.Errorf("column selection is not supported for wildcard subscriptions")
		}
		expressions, err := filterexpr.Parse(subscription.Filter)
		if err != nil {
			return err
		}
		rows, err := p.Query(ctx, `SELECT format('%I.%I',schemaname,tablename)::regclass::oid
			FROM pg_publication_tables WHERE pubname=$1
			AND ($2='*' OR schemaname=$2) AND ($3='*' OR tablename=$3)`, publication, schema, table)
		if err != nil {
			return err
		}
		var relations []uint32
		for rows.Next() {
			var oid uint32
			if err = rows.Scan(&oid); err != nil {
				rows.Close()
				return err
			}
			relations = append(relations, oid)
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		if len(relations) == 0 {
			return fmt.Errorf("no publication table matches schema=%s table=%s", schema, table)
		}
		for _, relation := range relations {
			columns, err := changeColumns(ctx, p, role, relation)
			if err != nil {
				return err
			}
			for _, selected := range subscription.Select {
				column, ok := columns[selected]
				if !ok || !column.selectable {
					return fmt.Errorf("invalid column for select %s", selected)
				}
			}
			for _, expression := range expressions {
				column, ok := columns[expression.Column]
				if !ok || !column.selectable {
					return fmt.Errorf("invalid column for filter %s", expression.Column)
				}
				if err := validateFilterExpression(ctx, p, expression, column); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

type changeColumn struct {
	selectable bool
	typeName   string
	arrayType  string
	typeOID    uint32
}

func changeColumns(ctx context.Context, p *pgxpool.Pool, role string, relation uint32) (map[string]changeColumn, error) {
	rows, err := p.Query(ctx, `SELECT a.attname,has_column_privilege($1,a.attrelid,a.attnum,'SELECT'),
		format_type(a.atttypid,a.atttypmod),COALESCE(format_type(t.typarray,NULL),''),a.atttypid
		FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid
		WHERE a.attrelid=$2 AND a.attnum>0 AND NOT a.attisdropped`, role, relation)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]changeColumn{}
	for rows.Next() {
		var name string
		var column changeColumn
		if err := rows.Scan(&name, &column.selectable, &column.typeName, &column.arrayType, &column.typeOID); err != nil {
			return nil, err
		}
		out[name] = column
	}
	return out, rows.Err()
}

func validateFilterExpression(ctx context.Context, p *pgxpool.Pool, expression filterexpr.Expression, column changeColumn) error {
	switch expression.Operator {
	case "is":
		value := strings.ToLower(expression.Value)
		if value != "null" && value != "true" && value != "false" && value != "unknown" {
			return fmt.Errorf("invalid value for is filter: must be null, true, false, or unknown")
		}
		if value != "null" && column.typeOID != 16 {
			return fmt.Errorf("is %s filter requires a boolean column", value)
		}
		return nil
	case "in":
		if arrayElementCount(expression.Value) > 100 {
			return fmt.Errorf("too many values for `in` filter; maximum 100")
		}
		if column.arrayType == "" {
			return fmt.Errorf("column type %s has no array type", column.typeName)
		}
		return validateInput(ctx, p, "{"+expression.Value+"}", column.arrayType)
	case "like", "ilike", "match", "imatch":
		operator := map[string]string{"like": "~~", "ilike": "~~*", "match": "~", "imatch": "~*"}[expression.Operator]
		var exists bool
		if err := p.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_operator WHERE oprname=$1 AND oprleft=to_regtype($2))`, operator, column.typeName).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("operator %s requires a compatible column type", expression.Operator)
		}
		if expression.Operator == "match" || expression.Operator == "imatch" {
			if err := p.QueryRow(ctx, `SELECT '' ~ $1`, expression.Value).Scan(new(bool)); err != nil {
				return fmt.Errorf("invalid regular expression for %s filter: %w", expression.Operator, err)
			}
		}
		return nil
	default:
		return validateInput(ctx, p, expression.Value, column.typeName)
	}
}

func validateInput(ctx context.Context, p *pgxpool.Pool, value, typeName string) error {
	var valid bool
	if err := p.QueryRow(ctx, `SELECT pg_input_is_valid($1,$2)`, value, typeName).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("filter value %q cannot be cast to %s", value, typeName)
	}
	return nil
}

func arrayElementCount(value string) int {
	reader := csv.NewReader(strings.NewReader(value))
	reader.LazyQuotes = true
	fields, err := reader.Read()
	if err != nil {
		return 101
	}
	return len(fields)
}

func (m *Manager) MatchFilter(ctx context.Context, t tenant.Tenant, access ChangeAccess, raw string, record, oldRecord map[string]any) (bool, error) {
	expressions, err := filterexpr.Parse(raw)
	if err != nil {
		return false, err
	}
	if len(expressions) == 0 {
		return true, nil
	}
	p, err := m.Pool(ctx, t)
	if err != nil {
		return false, err
	}
	for _, expression := range expressions {
		value, ok := record[expression.Column]
		if !ok {
			value, ok = oldRecord[expression.Column]
		}
		if !ok {
			return false, nil
		}
		typeName := access.ColumnTypes[expression.Column]
		if typeName == "" {
			return false, nil
		}
		matched, err := matchTypedExpression(ctx, p, expression, typeName, access.ArrayTypes[expression.Column], postgresText(value))
		if err != nil {
			return false, err
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

func matchTypedExpression(ctx context.Context, p *pgxpool.Pool, expression filterexpr.Expression, typeName, arrayType string, actual any) (bool, error) {
	condition, operand, err := filterCondition(expression, typeName, arrayType, "$1", "$2")
	if err != nil {
		return false, err
	}
	args := []any{actual}
	if operand != nil {
		args = append(args, *operand)
	}
	var matched bool
	if err := p.QueryRow(ctx, "SELECT "+condition, args...).Scan(&matched); err != nil {
		return false, err
	}
	return matched, nil
}

func postgresText(value any) any {
	if value == nil {
		return nil
	}
	switch value := value.(type) {
	case string:
		return value
	case []byte:
		return `\x` + hex.EncodeToString(value)
	case [16]byte:
		return uuid.UUID(value).String()
	case time.Time:
		return value.Format(time.RFC3339Nano)
	}
	kind := reflect.TypeOf(value).Kind()
	if kind == reflect.Map || kind == reflect.Slice || kind == reflect.Array || kind == reflect.Struct {
		raw, _ := json.Marshal(value)
		return string(raw)
	}
	return fmt.Sprint(value)
}

func probeInsert(ctx context.Context, tx pgx.Tx, topic, ext string) (bool, error) {
	name := "probe_" + ext
	if _, err := tx.Exec(ctx, "SAVEPOINT "+name); err != nil {
		return false, classifyAuthorizationError(err)
	}
	var insertedID uuid.UUID
	err := tx.QueryRow(ctx, `INSERT INTO realtime.messages(id,topic,extension) VALUES($1,$2,$3) RETURNING id`, uuid.New(), topic, ext).Scan(&insertedID)
	_, rollbackErr := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+name)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42501" {
			return false, nil
		}
		return false, classifyAuthorizationError(err)
	}
	if rollbackErr != nil {
		return false, classifyAuthorizationError(rollbackErr)
	}
	return true, nil
}

func classifyAuthorizationError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case pgErr.Code == "57014":
			return fmt.Errorf("%w: %v", ErrAuthorizationQueryCanceled, err)
		case pgErr.Code == "23514" && pgErr.TableName == "messages":
			return fmt.Errorf("%w: %v", ErrAuthorizationMissingPartition, err)
		default:
			return fmt.Errorf("%w: %v", ErrAuthorizationRLSPolicy, err)
		}
	}
	return unavailableAuthorizationError(err)
}

func unavailableAuthorizationError(err error) error {
	return fmt.Errorf("%w: %v", ErrTenantDatabaseUnavailable, err)
}

func authorizationConnectionError(err error) error {
	if errors.Is(err, ErrTenantDatabaseTooManyConnections) || errors.Is(err, ErrAuthorizationPoolExhausted) || errors.Is(err, ErrTenantConnectRateLimit) {
		return err
	}
	return unavailableAuthorizationError(err)
}

func acquireAuthorizationConnection(ctx context.Context, pool *pgxpool.Pool, t tenant.Tenant) (*pgxpool.Conn, error) {
	acquireCtx, cancel := context.WithTimeout(ctx, authorizationQueueTimeout(t))
	defer cancel()
	conn, err := pool.Acquire(acquireCtx)
	if err == nil {
		return conn, nil
	}
	if errors.Is(acquireCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
		return nil, fmt.Errorf("%w: %v", ErrAuthorizationPoolExhausted, err)
	}
	return nil, classifyAuthorizationError(err)
}

func (m *Manager) authorizationAllowed(t tenant.Tenant, now time.Time) bool {
	m.authMu.Lock()
	defer m.authMu.Unlock()
	window := m.authErrors[t.ExternalID]
	if window == nil {
		window = &rollingErrorWindow{}
		m.authErrors[t.ExternalID] = window
	}
	return window.allowed(int(tenantPoolSize(t)), now, authorizationErrorMaxBuckets)
}

func (m *Manager) recordAuthorizationError(tenantID string) {
	m.authMu.Lock()
	defer m.authMu.Unlock()
	window := m.authErrors[tenantID]
	if window == nil {
		window = &rollingErrorWindow{lastTick: time.Now(), buckets: []int{0}}
		m.authErrors[tenantID] = window
	}
	window.current++
}

func (m *Manager) connectionAllowed(tenantID string, now time.Time) bool {
	m.connectMu.Lock()
	defer m.connectMu.Unlock()
	window := m.connectErrors[tenantID]
	if window == nil {
		window = &rollingErrorWindow{}
		m.connectErrors[tenantID] = window
	}
	return window.allowed(connectErrorLimit, now, connectErrorMaxBuckets)
}

func (m *Manager) recordConnectionError(tenantID string) {
	m.connectMu.Lock()
	defer m.connectMu.Unlock()
	window := m.connectErrors[tenantID]
	if window == nil {
		window = &rollingErrorWindow{lastTick: time.Now(), buckets: []int{0}}
		m.connectErrors[tenantID] = window
	}
	window.current++
}

func (w *rollingErrorWindow) allowed(limit int, now time.Time, maxBuckets int) bool {
	w.advance(now, maxBuckets)
	sum := 0
	for _, count := range w.buckets {
		sum += count
	}
	return sum < limit
}

func (w *rollingErrorWindow) advance(now time.Time, maxBuckets int) {
	if w.lastTick.IsZero() {
		// Native RateCounter schedules an immediate zero tick when first used.
		w.lastTick = now
		w.buckets = []int{0}
		return
	}
	elapsed := int(now.Sub(w.lastTick) / authorizationErrorTick)
	if elapsed <= 0 {
		return
	}
	w.lastTick = w.lastTick.Add(time.Duration(elapsed) * authorizationErrorTick)
	if elapsed > maxBuckets {
		w.current = 0
		w.buckets = make([]int, maxBuckets)
		return
	}
	for tick := 0; tick < elapsed; tick++ {
		count := 0
		if tick == 0 {
			count = w.current
			w.current = 0
		}
		w.buckets = append([]int{count}, w.buckets...)
		if len(w.buckets) > maxBuckets {
			w.buckets = w.buckets[:maxBuckets]
		}
	}
}

func setting(t tenant.Tenant, k string) string {
	s, _ := t.PostgresSettings()
	v, _ := s[k].(string)
	return v
}
func safeIdent(v string) bool {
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
func quoteLiteral(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }
