package server

import (
	"bytes"
	"testing"
	"time"

	"github.com/supabase-community/go-realtime/internal/store"
)

func TestValidateReadOnlySQL(t *testing.T) {
	for _, query := range []string{"SELECT 1", "  with values AS (SELECT 1) SELECT * FROM values;  "} {
		if _, err := validateReadOnlySQL(query); err != nil {
			t.Fatalf("valid query %q: %v", query, err)
		}
	}
	for _, query := range []string{"", "DELETE FROM tenants", "UPDATE tenants SET name='bad'"} {
		if _, err := validateReadOnlySQL(query); err == nil {
			t.Fatalf("invalid query %q was accepted", query)
		}
	}
}

func TestFormatSQLInspectorRowsMasksSensitiveColumns(t *testing.T) {
	when := time.Date(2026, 9, 13, 1, 2, 3, 0, time.UTC)
	result := store.QueryResult{
		Columns: []string{"external_id", "jwt_secret", "binary", "metadata", "created_at", "nullable"},
		Rows:    [][]any{{"tenant-one", "must-not-leak", []byte{0xff, 0x00}, map[string]any{"ok": true}, when, nil}},
	}
	rows := formatSQLInspectorRows(result)
	if len(rows) != 1 || len(rows[0]) != len(result.Columns) {
		t.Fatalf("unexpected row shape: %#v", rows)
	}
	if rows[0][1] != "***" {
		t.Fatalf("sensitive value was not masked: %#v", rows[0])
	}
	if rows[0][2] != "ff00" || rows[0][3] != `{"ok":true}` || rows[0][5] != "NULL" || !bytes.Contains([]byte(rows[0][4]), []byte("2026-09-13")) {
		t.Fatalf("formatted values mismatch: %#v", rows[0])
	}
}
