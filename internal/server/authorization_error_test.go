package server

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/supabase-community/go-realtime/internal/tenantdb"
)

func TestPrivateAuthorizationErrorResponses(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		status  int
		message string
	}{
		{name: "query canceled", err: tenantdb.ErrAuthorizationQueryCanceled, status: 422, message: "Query canceled"},
		{name: "missing partition", err: tenantdb.ErrAuthorizationMissingPartition, status: 422, message: "Missing messages partition"},
		{name: "pool exhausted", err: tenantdb.ErrAuthorizationPoolExhausted, status: 429, message: "Connection pool exhausted"},
		{name: "database capacity", err: tenantdb.ErrTenantDatabaseTooManyConnections, status: 422, message: "Tenant database has too many connections"},
		{name: "database unavailable", err: tenantdb.ErrTenantDatabaseUnavailable, status: 422, message: "Tenant database unavailable"},
		{name: "connect rate", err: tenantdb.ErrTenantConnectRateLimit, status: 422, message: "Connect rate limit reached"},
		{name: "RLS", err: tenantdb.ErrAuthorizationRLSPolicy, status: 422, message: "RLS policy error"},
		{name: "unexpected", err: errors.New("boom"), status: 500, message: "Unable to authorize broadcast"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			writePrivateAuthorizationError(recorder, test.err)
			var response map[string]any
			_ = json.Unmarshal(recorder.Body.Bytes(), &response)
			if recorder.Code != test.status || response["message"] != test.message {
				t.Fatalf("response = %d %s, want %d %q", recorder.Code, recorder.Body.String(), test.status, test.message)
			}
			if recorder.Header().Get("content-type") != "application/json; charset=utf-8" {
				t.Fatalf("content-type = %q", recorder.Header().Get("content-type"))
			}
		})
	}
}

func TestPrivateJoinAuthorizationErrors(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{err: tenantdb.ErrAuthorizationPoolExhausted, want: "IncreaseConnectionPool: Please increase your connection pool size"},
		{err: tenantdb.ErrTenantDatabaseTooManyConnections, want: "DatabaseLackOfConnections: Database can't accept more connections, Realtime won't connect"},
		{err: tenantdb.ErrTenantDatabaseUnavailable, want: "UnableToConnectToProject: Realtime was unable to connect to the project database"},
		{err: tenantdb.ErrTenantConnectRateLimit, want: "DatabaseConnectionRateLimitReached: Too many database connections attempts per second"},
		{err: tenantdb.ErrAuthorizationMissingPartition, want: "MissingPartition: Realtime was unable to find the expected messages partition"},
		{err: errors.New("boom"), want: "UnableToSetPolicies: Realtime was unable to connect to the project database"},
	}
	for _, test := range tests {
		if got := privateJoinAuthorizationError(test.err); got != test.want {
			t.Errorf("privateJoinAuthorizationError(%v) = %q, want %q", test.err, got, test.want)
		}
	}
}
