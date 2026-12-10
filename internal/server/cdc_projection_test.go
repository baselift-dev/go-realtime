package server

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/supabase-community/go-realtime/internal/cdc"
	"github.com/supabase-community/go-realtime/internal/tenantdb"
)

func TestProjectChangeNormalizesPostgresWireValues(t *testing.T) {
	timestamp := time.Date(2024, time.January, 2, 3, 4, 5, 120_000_000, time.FixedZone("test", 2*60*60))
	change := cdc.Change{
		Columns: []cdc.Column{
			{Name: "bytes_value", Type: "bytea"},
			{Name: "ts_value", Type: "timestamptz"},
			{Name: "local_ts", Type: "timestamp"},
			{Name: "text_value", Type: "text"},
		},
		New: map[string]any{
			"bytes_value": []byte{0, 1, 255},
			"ts_value":    timestamp,
			"local_ts":    timestamp,
			"text_value":  "héllo",
		},
	}
	access := tenantdb.ChangeAccess{
		Selectable: map[string]bool{"bytes_value": true, "ts_value": true, "local_ts": true, "text_value": true},
		PrimaryKey: map[string]bool{},
		ColumnTypes: map[string]string{
			"bytes_value": "bytea",
			"ts_value":    "timestamp with time zone",
			"local_ts":    "timestamp without time zone",
			"text_value":  "text",
		},
	}

	got := projectChange(change, nil, access, false).New
	if got["bytes_value"] != "0001ff" {
		t.Fatalf("bytea = %#v, want lowercase hex", got["bytes_value"])
	}
	if got["ts_value"] != "2024-01-02T01:04:05.12+00:00" {
		t.Fatalf("timestamptz = %#v", got["ts_value"])
	}
	if got["local_ts"] != "2024-01-02T03:04:05.12" {
		t.Fatalf("timestamp = %#v", got["local_ts"])
	}
	if got["text_value"] != "héllo" {
		t.Fatalf("text = %#v", got["text_value"])
	}
}

func TestProjectChangeLargeRecordMatchesNative413Projection(t *testing.T) {
	change := cdc.Change{
		Schema: "public", Table: "large_rows", EventType: "INSERT",
		Columns: []cdc.Column{{Name: "id", Type: "int8"}, {Name: "small_value", Type: "text"}, {Name: "large_value", Type: "text"}},
		New:     map[string]any{"id": int64(7), "small_value": "kept", "large_value": strings.Repeat("x", 65)},
	}
	access := tenantdb.ChangeAccess{
		Selectable:  map[string]bool{"id": true, "small_value": true, "large_value": true},
		PrimaryKey:  map[string]bool{"id": true},
		ColumnTypes: map[string]string{"id": "bigint", "small_value": "text", "large_value": "text"},
	}

	got := projectChange(change, nil, access, true)
	if len(got.Columns) != 3 {
		t.Fatalf("columns = %#v, want all metadata", got.Columns)
	}
	if got.New["id"] != int64(7) || got.New["small_value"] != "kept" {
		t.Fatalf("small fields = %#v", got.New)
	}
	if _, exists := got.New["large_value"]; exists {
		t.Fatalf("large field was not removed: %#v", got.New)
	}
	if len(got.Errors) != 1 || got.Errors[0] != "Error 413: Payload Too Large" {
		t.Fatalf("errors = %#v", got.Errors)
	}
}

func TestChangeExceedsMaxRecordBytes(t *testing.T) {
	change := cdc.Change{Schema: "public", Table: "items", EventType: "INSERT", New: map[string]any{"value": "large"}}
	raw, err := json.Marshal(change)
	if err != nil {
		t.Fatal(err)
	}
	if changeExceedsMaxRecordBytes(change, len(raw)) {
		t.Fatal("equal-size payload must be accepted")
	}
	if !changeExceedsMaxRecordBytes(change, len(raw)-1) {
		t.Fatal("over-limit payload must be rejected")
	}
}
