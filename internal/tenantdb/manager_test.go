package tenantdb

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	filterexpr "github.com/supabase-community/go-realtime/internal/filter"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

func TestClassifyAuthorizationError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want error
	}{
		{name: "query canceled", err: &pgconn.PgError{Code: "57014"}, want: ErrAuthorizationQueryCanceled},
		{name: "missing messages partition", err: &pgconn.PgError{Code: "23514", TableName: "messages"}, want: ErrAuthorizationMissingPartition},
		{name: "other check violation", err: &pgconn.PgError{Code: "23514", TableName: "other"}, want: ErrAuthorizationRLSPolicy},
		{name: "other postgres error", err: &pgconn.PgError{Code: "22023"}, want: ErrAuthorizationRLSPolicy},
		{name: "connection error", err: errors.New("connection closed"), want: ErrTenantDatabaseUnavailable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := classifyAuthorizationError(test.err); !errors.Is(got, test.want) {
				t.Fatalf("classifyAuthorizationError() = %v, want wrapped %v", got, test.want)
			}
		})
	}
}

func TestTenantPoolSettings(t *testing.T) {
	tenantWith := func(settings map[string]any) tenant.Tenant {
		return tenant.Tenant{Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: settings}}}
	}
	tests := []struct {
		name        string
		settings    map[string]any
		pool        int32
		requirement int
	}{
		{name: "native defaults", settings: map[string]any{}, pool: 1, requirement: 10},
		{name: "configured pools", settings: map[string]any{"db_pool": float64(5), "subs_pool_size": float64(4)}, pool: 5, requirement: 17},
		{name: "legacy misspelling", settings: map[string]any{"subcriber_pool_size": "7"}, pool: 1, requirement: 16},
		{name: "invalid values", settings: map[string]any{"db_pool": float64(1.5), "subs_pool_size": -1}, pool: 1, requirement: 10},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tenant := tenantWith(test.settings)
			if got := tenantPoolSize(tenant); got != test.pool {
				t.Fatalf("tenantPoolSize() = %d, want %d", got, test.pool)
			}
			if got := tenantPoolRequirement(tenant); got != test.requirement {
				t.Fatalf("tenantPoolRequirement() = %d, want %d", got, test.requirement)
			}
		})
	}
}

func TestAuthorizationQueueTimeout(t *testing.T) {
	defaultTenant := tenant.Tenant{Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{}}}}
	if got := authorizationQueueTimeout(defaultTenant); got != 10*time.Second {
		t.Fatalf("default authorization queue timeout = %s", got)
	}
	configured := tenant.Tenant{Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{"db_queue_target": float64(125)}}}}
	if got := authorizationQueueTimeout(configured); got != 250*time.Millisecond {
		t.Fatalf("configured authorization queue timeout = %s", got)
	}
	zero := tenant.Tenant{Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{"db_queue_target": 0}}}}
	if got := authorizationQueueTimeout(zero); got != 0 {
		t.Fatalf("zero authorization queue timeout = %s", got)
	}
	large := tenant.Tenant{Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{"db_queue_target": "15000"}}}}
	if got := authorizationQueueTimeout(large); got != 30*time.Second {
		t.Fatalf("large authorization queue timeout = %s", got)
	}
}

func committed(value bool) *bool { return &value }

func TestEvaluateRLSVisibilityRetriesOnlyUncommittedRows(t *testing.T) {
	result := make([]ChangeAccess, 3)
	attempts := 0
	err := evaluateRLSVisibilityWithRetry(context.Background(), []int{0, 1, 2}, result, func(indexes []int) ([]rlsVisibility, error) {
		attempts++
		out := make([]rlsVisibility, len(indexes))
		for k, index := range indexes {
			// Row 0 is visible at once; rows 1 and 2 become visible once their
			// commit reaches the snapshot (attempts 2 and 3).
			visible := index == 0 || attempts >= index+1
			out[k] = rlsVisibility{visible: visible, committed: committed(visible)}
		}
		return out, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	for index := range result {
		if !result[index].Visible {
			t.Fatalf("result %d remained hidden", index)
		}
	}
	if result[0].RLSRetried || result[0].RLSRecovered {
		t.Fatalf("initially visible result marked retried: %#v", result[0])
	}
	for _, index := range []int{1, 2} {
		if !result[index].RLSRetried || !result[index].RLSRecovered {
			t.Fatalf("result %d retry flags = %#v", index, result[index])
		}
	}
}

func TestEvaluateRLSVisibilityDoesNotRetryPolicyDenial(t *testing.T) {
	result := make([]ChangeAccess, 2)
	attempts := 0
	err := evaluateRLSVisibilityWithRetry(context.Background(), []int{0, 1}, result, func(indexes []int) ([]rlsVisibility, error) {
		attempts++
		out := make([]rlsVisibility, len(indexes))
		for k, index := range indexes {
			// Both transactions are visible to the snapshot; row 1 is hidden by policy.
			out[k] = rlsVisibility{visible: index == 0, committed: committed(true)}
		}
		return out, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1: a denial under a snapshot that includes the commit is final", attempts)
	}
	if !result[0].Visible || result[0].RLSRetried {
		t.Fatalf("visible result changed: %#v", result[0])
	}
	if result[1].Visible || result[1].RLSRetried || result[1].RLSRecovered {
		t.Fatalf("policy denial changed: %#v", result[1])
	}
}

func shortRLSRetries(t *testing.T) {
	t.Helper()
	previous := rlsVisibilityRetryDelays
	rlsVisibilityRetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond, time.Millisecond}
	t.Cleanup(func() { rlsVisibilityRetryDelays = previous })
}

func TestEvaluateRLSVisibilityFailsWhenACommitNeverBecomesVisible(t *testing.T) {
	shortRLSRetries(t)
	result := make([]ChangeAccess, 2)
	attempts := 0
	err := evaluateRLSVisibilityWithRetry(context.Background(), []int{0, 1}, result, func(indexes []int) ([]rlsVisibility, error) {
		attempts++
		out := make([]rlsVisibility, len(indexes))
		for k, index := range indexes {
			// Row 0 is denied by policy; row 1's transaction never shows up.
			out[k] = rlsVisibility{visible: false, committed: committed(index == 0)}
		}
		return out, nil
	})
	if !errors.Is(err, ErrChangeNotYetVisible) {
		t.Fatalf("error = %v, want ErrChangeNotYetVisible: the row must not be treated as denied", err)
	}
	if attempts != 1+len(rlsVisibilityRetryDelays) {
		t.Fatalf("attempts = %d, want %d", attempts, 1+len(rlsVisibilityRetryDelays))
	}
}

func TestEvaluateRLSVisibilityUnknownTransactionUsesLegacyRetries(t *testing.T) {
	shortRLSRetries(t)
	result := make([]ChangeAccess, 1)
	attempts := 0
	err := evaluateRLSVisibilityWithRetry(context.Background(), []int{0}, result, func(indexes []int) ([]rlsVisibility, error) {
		attempts++
		return []rlsVisibility{{visible: false}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 1+legacyRLSRetries {
		t.Fatalf("attempts = %d, want %d", attempts, 1+legacyRLSRetries)
	}
	if result[0].Visible || !result[0].RLSRetried {
		t.Fatalf("unknown-transaction row flags = %#v", result[0])
	}
}

func TestFilterConditionMatchesSingleExpressionSQL(t *testing.T) {
	cases := []struct {
		expression filterexpr.Expression
		condition  string
		operand    *string
	}{
		{filterexpr.Expression{Column: "id", Operator: "eq", Value: "7"}, "COALESCE($1::text::bigint = $2::text::bigint,false)", ptr("7")},
		{filterexpr.Expression{Column: "id", Operator: "eq", Value: "7", Negate: true}, "(NOT COALESCE($1::text::bigint = $2::text::bigint,false))", ptr("7")},
		{filterexpr.Expression{Column: "id", Operator: "in", Value: "1,2"}, "COALESCE($1::text::bigint = ANY($2::text::bigint[]),false)", ptr("{1,2}")},
		{filterexpr.Expression{Column: "id", Operator: "is", Value: "null", Negate: true}, "($1::text::bigint IS NOT NULL)", nil},
		{filterexpr.Expression{Column: "id", Operator: "isdistinct", Value: "3"}, "($1::text::bigint IS DISTINCT FROM $2::text::bigint)", ptr("3")},
	}
	for _, tc := range cases {
		condition, operand, err := filterCondition(tc.expression, "bigint", "bigint[]", "$1", "$2")
		if err != nil {
			t.Fatal(err)
		}
		if condition != tc.condition {
			t.Fatalf("%+v condition = %q, want %q", tc.expression, condition, tc.condition)
		}
		if (operand == nil) != (tc.operand == nil) || operand != nil && *operand != *tc.operand {
			t.Fatalf("%+v operand = %v, want %v", tc.expression, operand, tc.operand)
		}
	}
	if _, _, err := filterCondition(filterexpr.Expression{Column: "id", Operator: "bogus", Value: "1"}, "bigint", "bigint[]", "$1", "$2"); err == nil {
		t.Fatal("unsupported operator accepted")
	}
}

func ptr(value string) *string { return &value }

func TestAuthorizationErrorWindow(t *testing.T) {
	start := time.Unix(1_000, 0)
	window := &rollingErrorWindow{}
	if !window.allowed(1, start, authorizationErrorMaxBuckets) {
		t.Fatal("new authorization window must allow")
	}
	window.current++
	if !window.allowed(1, start.Add(999*time.Millisecond), authorizationErrorMaxBuckets) {
		t.Fatal("current native bucket must not trigger before its tick")
	}
	if window.allowed(1, start.Add(time.Second), authorizationErrorMaxBuckets) {
		t.Fatal("completed error bucket must trigger the pool-size limit")
	}
	if window.allowed(1, start.Add(30*time.Second), authorizationErrorMaxBuckets) {
		t.Fatal("error bucket must remain in the 30-bucket window")
	}
	if !window.allowed(1, start.Add(31*time.Second), authorizationErrorMaxBuckets) {
		t.Fatal("error bucket must expire after 30 completed seconds")
	}

	threshold := &rollingErrorWindow{}
	if !threshold.allowed(3, start, authorizationErrorMaxBuckets) {
		t.Fatal("new threshold window must allow")
	}
	threshold.current = 2
	if !threshold.allowed(3, start.Add(time.Second), authorizationErrorMaxBuckets) {
		t.Fatal("two errors must remain below db_pool=3")
	}
	threshold.current++
	if threshold.allowed(3, start.Add(2*time.Second), authorizationErrorMaxBuckets) {
		t.Fatal("three rolling errors must trigger db_pool=3")
	}
}

func TestConnectErrorWindow(t *testing.T) {
	start := time.Unix(2_000, 0)
	window := &rollingErrorWindow{}
	if !window.allowed(connectErrorLimit, start, connectErrorMaxBuckets) {
		t.Fatal("new connect window must allow")
	}
	window.current = connectErrorLimit
	if !window.allowed(connectErrorLimit, start.Add(999*time.Millisecond), connectErrorMaxBuckets) {
		t.Fatal("current connect-error bucket must not trigger before its tick")
	}
	if window.allowed(connectErrorLimit, start.Add(time.Second), connectErrorMaxBuckets) {
		t.Fatal("three completed connect errors must trigger the limit")
	}
	if window.allowed(connectErrorLimit, start.Add(5*time.Second), connectErrorMaxBuckets) {
		t.Fatal("connect-error bucket must remain in the five-bucket window")
	}
	if !window.allowed(connectErrorLimit, start.Add(6*time.Second), connectErrorMaxBuckets) {
		t.Fatal("connect-error bucket must expire after five completed seconds")
	}
}

func TestPoolCoalescesConcurrentConnectionAttempts(t *testing.T) {
	manager := NewManager()
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	wantErr := errors.New("connection failed")
	manager.poolFactory = func(context.Context, tenant.Tenant) (*pgxpool.Pool, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return nil, wantErr
	}

	tenantFixture := tenant.Tenant{ExternalID: "single-flight-tenant"}
	const callers = 12
	errorsSeen := make(chan error, callers)
	var ready sync.WaitGroup
	ready.Add(callers)
	start := make(chan struct{})
	for i := 0; i < callers; i++ {
		go func() {
			ready.Done()
			<-start
			_, err := manager.Pool(context.Background(), tenantFixture)
			errorsSeen <- err
		}()
	}
	ready.Wait()
	close(start)
	<-started
	// Let every caller observe the in-flight attempt before it completes.
	time.Sleep(25 * time.Millisecond)
	close(release)
	for i := 0; i < callers; i++ {
		if err := <-errorsSeen; !errors.Is(err, wantErr) {
			t.Fatalf("caller %d error = %v, want %v", i, err, wantErr)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("pool factory calls = %d, want 1", got)
	}
	manager.connectMu.Lock()
	window := manager.connectErrors[tenantFixture.ExternalID]
	count := 0
	if window != nil {
		count = window.current
	}
	manager.connectMu.Unlock()
	if count != 1 {
		t.Fatalf("recorded connect errors = %d, want 1", count)
	}
}
