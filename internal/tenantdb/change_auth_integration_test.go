//go:build integration

package tenantdb

// Integration test of batched change authorization against a real PostgreSQL.
// It creates and drops its own database; run it against a disposable server:
//
//	GO_REALTIME_TEST_PG_HOST=127.0.0.1 GO_REALTIME_TEST_PG_PORT=5432 \
//	GO_REALTIME_TEST_PG_USER=supabase_admin GO_REALTIME_TEST_PG_PASSWORD=... \
//	go test -tags integration -run Integration ./internal/tenantdb/

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/supabase-community/go-realtime/internal/auth"
	filterexpr "github.com/supabase-community/go-realtime/internal/filter"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

func integrationTenant(t *testing.T) (tenant.Tenant, func()) {
	t.Helper()
	host, port := os.Getenv("GO_REALTIME_TEST_PG_HOST"), os.Getenv("GO_REALTIME_TEST_PG_PORT")
	user, password := os.Getenv("GO_REALTIME_TEST_PG_USER"), os.Getenv("GO_REALTIME_TEST_PG_PASSWORD")
	if host == "" || port == "" || user == "" || password == "" {
		t.Skip("GO_REALTIME_TEST_PG_* not set")
	}
	admin := func(db string) string {
		u := &url.URL{Scheme: "postgres", User: url.UserPassword(user, password), Host: net.JoinHostPort(host, port), Path: "/" + db, RawQuery: "sslmode=disable"}
		return u.String()
	}
	ctx := context.Background()
	name := fmt.Sprintf("go_realtime_cdc_auth_%d", time.Now().UnixNano())
	root, err := pgx.Connect(ctx, admin("postgres"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = root.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, admin(name))
	if err != nil {
		t.Fatal(err)
	}
	setup := []string{
		`CREATE TABLE public.items (id bigint PRIMARY KEY, owner text NOT NULL, room int NOT NULL, secret text)`,
		`ALTER TABLE public.items ENABLE ROW LEVEL SECURITY`,
		`CREATE POLICY items_owner ON public.items FOR SELECT TO authenticated USING (owner = current_setting('request.jwt.claim.sub', true))`,
		`GRANT SELECT (id, owner, room) ON public.items TO authenticated`,
		`CREATE TABLE public.open_items (id bigint PRIMARY KEY, note text)`,
		`GRANT SELECT ON public.open_items TO authenticated`,
		`CREATE TABLE public.no_key (note text)`,
		`GRANT SELECT ON public.no_key TO authenticated`,
		`CREATE TABLE public.hidden_key (id bigint PRIMARY KEY, note text)`,
		`GRANT SELECT (note) ON public.hidden_key TO authenticated`,
		`INSERT INTO public.items VALUES (1, 'alice', 7, 'a'), (2, 'bob', 7, 'b'), (3, 'alice', 8, 'c')`,
		`CREATE TABLE public.pairs (a int, b text, owner text NOT NULL, PRIMARY KEY (a, b))`,
		`ALTER TABLE public.pairs ENABLE ROW LEVEL SECURITY`,
		`CREATE POLICY pairs_owner ON public.pairs FOR SELECT TO authenticated USING (owner = current_setting('request.jwt.claim.sub', true))`,
		`GRANT SELECT ON public.pairs TO authenticated`,
		`INSERT INTO public.pairs VALUES (1, 'x', 'alice'), (1, 'y', 'bob')`,
	}
	for _, statement := range setup {
		if _, err = conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	conn.Close(ctx)
	value := tenant.Tenant{ExternalID: name, Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{
		"db_host": host, "db_port": port, "db_name": name, "db_user": user, "db_password": password,
	}}}}
	return value, func() {
		_, _ = root.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
		root.Close(context.Background())
	}
}

func nextXid(t *testing.T, m *Manager, value tenant.Tenant) uint64 {
	t.Helper()
	p, err := m.Pool(context.Background(), value)
	if err != nil {
		t.Fatal(err)
	}
	var next string
	if err = p.QueryRow(context.Background(), `SELECT pg_snapshot_xmax(pg_current_snapshot())::text`).Scan(&next); err != nil {
		t.Fatal(err)
	}
	parsed, err := strconv.ParseUint(next, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func TestIntegrationAuthorizeChangesBatch(t *testing.T) {
	value, cleanup := integrationTenant(t)
	defer cleanup()
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	committedXid := nextXid(t, m, value) - 1 // already committed (setup ran before)
	futureXid := nextXid(t, m, value) + 1000
	alice := ChangeIdentity{Claims: auth.Claims{"role": "authenticated", "sub": "alice"}}
	bob := ChangeIdentity{Claims: auth.Claims{"role": "authenticated", "sub": "bob"}}
	changes := []ChangeAuthorization{
		{Schema: "public", Table: "items", Event: "INSERT", Record: map[string]any{"id": 1, "owner": "alice"}, Xid: committedXid},  // 0 alice's row
		{Schema: "public", Table: "items", Event: "INSERT", Record: map[string]any{"id": 2, "owner": "bob"}, Xid: committedXid},    // 1 bob's row
		{Schema: "public", Table: "items", Event: "UPDATE", Record: map[string]any{"id": 99, "owner": "alice"}, Xid: committedXid}, // 2 deleted since: hidden for all
		{Schema: "public", Table: "items", Event: "DELETE", OldRecord: map[string]any{"id": 2}, Xid: committedXid},                 // 3 DELETE: visible, PK only
		{Schema: "public", Table: "open_items", Event: "INSERT", Record: map[string]any{"id": 5}, Xid: committedXid},               // 4 no RLS
		{Schema: "public", Table: "no_key", Event: "INSERT", Record: map[string]any{"note": "x"}, Xid: committedXid},               // 5 400 no primary key
		{Schema: "public", Table: "hidden_key", Event: "INSERT", Record: map[string]any{"id": 1}, Xid: committedXid},               // 6 401
		{Schema: "public", Table: "dropped_table", Event: "INSERT", Record: map[string]any{"id": 1}, Xid: committedXid},            // 7 relation gone: deny
		{Schema: "public", Table: "items", Event: "INSERT", Record: map[string]any{"owner": "alice"}, Xid: committedXid},           // 8 400 missing primary key
		{Schema: "public", Table: "items", Event: "INSERT", Record: map[string]any{"id": 3, "owner": "alice"}},                     // 9 unknown transaction id: alice's row
		{Schema: "public", Table: "items", Event: "INSERT", Record: map[string]any{"id": 97, "owner": "alice"}},                    // 10 unknown transaction id, no such row
	}
	all := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	start := time.Now()
	result, err := m.AuthorizeChangesBatch(ctx, value, changes, []ChangeIdentity{alice, bob, alice}, [][]int{all, all, {1, 0}})
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	type want struct {
		visible, retried bool
		errors           string
	}
	expect := func(identity string, got []ChangeAccess, wants []want) {
		t.Helper()
		for k, w := range wants {
			errs := ""
			if len(got[k].Errors) > 0 {
				errs = got[k].Errors[0]
			}
			if got[k].Visible != w.visible || got[k].RLSRetried != w.retried || errs != w.errors {
				t.Fatalf("%s change %d: visible=%v retried=%v errors=%q, want %+v", identity, k, got[k].Visible, got[k].RLSRetried, errs, w)
			}
		}
	}
	common := []want{
		{}, {}, {}, // RLS rows, set per identity below
		{visible: true},
		{visible: true},
		{visible: true, errors: "Error 400: Bad Request, no primary key"},
		{visible: true, errors: "Error 401: Unauthorized"},
		{},
		{visible: true, errors: "Error 400: Bad Request, missing primary key"},
		{retried: true}, // hidden from bob after the rechecks an unknown transaction id gets; visible to alice (below)
		{retried: true},
	}
	aliceWants := append([]want(nil), common...)
	aliceWants[0] = want{visible: true}
	aliceWants[9] = want{visible: true}
	bobWants := append([]want(nil), common...)
	bobWants[1] = want{visible: true}
	expect("alice", result[0], aliceWants)
	expect("bob", result[1], bobWants)
	expect("alice-again", result[2], []want{{}, {visible: true}})
	if !result[0][3].PrimaryKey["id"] || result[0][3].Selectable["secret"] {
		t.Fatalf("column metadata = %#v", result[0][3])
	}
	// Only rows with an unknown transaction id may be rechecked (2 ms and 8 ms);
	// a policy denial under a snapshot that has the commit must not wait.
	if elapsed > 500*time.Millisecond {
		t.Fatalf("batch took %v", elapsed)
	}

	// A committed transaction that never becomes visible fails the batch: its
	// rows must not be delivered as if policy denied them.
	previous := rlsVisibilityRetryDelays
	rlsVisibilityRetryDelays = []time.Duration{time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond}
	defer func() { rlsVisibilityRetryDelays = previous }()
	pending := []ChangeAuthorization{{Schema: "public", Table: "items", Event: "INSERT", Record: map[string]any{"id": 98, "owner": "alice"}, Xid: futureXid}}
	if _, err = m.AuthorizeChangesBatch(ctx, value, pending, []ChangeIdentity{alice}, [][]int{{0}}); !errors.Is(err, ErrChangeNotYetVisible) {
		t.Fatalf("future transaction: error = %v, want ErrChangeNotYetVisible", err)
	}

	// The single-identity API matches the batch.
	single, err := m.AuthorizeChanges(ctx, value, bob.Claims, nil, changes[:2])
	if err != nil {
		t.Fatal(err)
	}
	if single[0].Visible || !single[1].Visible {
		t.Fatalf("single-identity result = %+v", single)
	}
}

func TestIntegrationMatchFiltersAgreesWithMatchFilter(t *testing.T) {
	value, cleanup := integrationTenant(t)
	defer cleanup()
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	access := ChangeAccess{ColumnTypes: map[string]string{"room": "integer", "owner": "text", "secret": "text"}, ArrayTypes: map[string]string{"room": "integer[]", "owner": "text[]", "secret": "text[]"}}
	record := map[string]any{"room": 7, "owner": "alice", "secret": nil}
	filters := []string{"room=eq.7", "room=eq.07", "room=neq.7", "room=in.(1,7)", "room=not.in.(1,7)", "room=gt.6", "room=lte.6", "owner=like.al%", "owner=ilike.AL%", "secret=is.null", "secret=not.is.null", "owner=isdistinct.bob", "owner=not.isdistinct.alice", "owner=match.^a", "owner=imatch.^A"}
	var checks []FilterCheck
	var spans [][2]int
	for _, raw := range filters {
		expressions, err := filterexpr.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		begin := len(checks)
		for _, expression := range expressions {
			checks = append(checks, FilterCheck{Expression: expression, TypeName: access.ColumnTypes[expression.Column], ArrayType: access.ArrayTypes[expression.Column], Value: record[expression.Column]})
		}
		spans = append(spans, [2]int{begin, len(checks)})
	}
	batched, err := m.MatchFilters(ctx, value, checks)
	if err != nil {
		t.Fatal(err)
	}
	for i, raw := range filters {
		single, err := m.MatchFilter(ctx, value, access, raw, record, nil)
		if err != nil {
			t.Fatal(err)
		}
		all := true
		for k := spans[i][0]; k < spans[i][1]; k++ {
			all = all && batched[k]
		}
		if all != single {
			t.Fatalf("filter %s: batched %v, single %v", raw, all, single)
		}
	}
}

// The visibility check must stay a primary-key index lookup under RLS: a key
// computed from a record or JSON expression, or a hashed EXISTS subplan, turns
// it into a sequential scan that evaluates the policy on every row.
func TestIntegrationVisibilityQueryUsesPrimaryKeyIndex(t *testing.T) {
	value, cleanup := integrationTenant(t)
	defer cleanup()
	m := NewManager()
	defer m.Close()
	ctx := context.Background()
	p, err := m.Pool(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		`INSERT INTO public.items SELECT g, 'carol', 1, 'x' FROM generate_series(10, 20000) AS g`,
		`INSERT INTO public.pairs SELECT g, 'z', 'carol' FROM generate_series(10, 20000) AS g`,
		`ANALYZE public.items`, `ANALYZE public.pairs`,
	} {
		if _, err = p.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	plan := func(table string, keys []string, records string) string {
		t.Helper()
		tx, err := p.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err = tx.Exec(ctx, setRLSIdentity, "authenticated", `{"role":"authenticated","sub":"alice"}`, "alice", "{}"); err != nil {
			t.Fatal(err)
		}
		rows, err := tx.Query(ctx, "EXPLAIN (COSTS OFF) "+visibilityQuery("public", table, keys), records, []*string{nil, nil, nil})
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var lines []string
		for rows.Next() {
			var line string
			if err = rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			lines = append(lines, line)
		}
		return strings.Join(lines, "\n")
	}
	for _, tc := range []struct {
		table, index string
		keys         []string
		records      string
	}{
		{"items", "items_pkey", []string{"id"}, `[{"id":1},{"id":2},{"id":3}]`},
		{"pairs", "pairs_pkey", []string{"a", "b"}, `[{"a":1,"b":"x"},{"a":1,"b":"y"},{"a":2,"b":"x"}]`},
	} {
		got := plan(tc.table, tc.keys, tc.records)
		if !strings.Contains(got, "Index Scan using "+tc.index) && !strings.Contains(got, "Index Only Scan using "+tc.index) || strings.Contains(got, "Seq Scan on "+tc.table) {
			t.Fatalf("%s visibility plan is not a primary-key lookup:\n%s", tc.table, got)
		}
	}

	// Composite keys authorize correctly.
	changes := []ChangeAuthorization{
		{Schema: "public", Table: "pairs", Event: "INSERT", Record: map[string]any{"a": 1, "b": "x", "owner": "alice"}, Xid: nextXid(t, m, value) - 1},
		{Schema: "public", Table: "pairs", Event: "INSERT", Record: map[string]any{"a": 1, "b": "y", "owner": "bob"}, Xid: nextXid(t, m, value) - 1},
	}
	result, err := m.AuthorizeChanges(ctx, value, auth.Claims{"role": "authenticated", "sub": "alice"}, nil, changes)
	if err != nil {
		t.Fatal(err)
	}
	if !result[0].Visible || result[1].Visible || result[1].RLSRetried {
		t.Fatalf("composite-key result = %+v", result)
	}
}
