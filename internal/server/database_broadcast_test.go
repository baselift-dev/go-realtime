package server

import (
	"bytes"
	"testing"
	"time"

	"github.com/supabase-community/go-realtime/internal/cdc"
	"github.com/supabase-community/go-realtime/internal/metrics"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

func TestParseDatabaseBroadcast(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	tests := []struct {
		name     string
		row      map[string]any
		ok       bool
		encoding byte
		body     []byte
	}{
		{
			name: "json",
			row: map[string]any{
				"id": "message-1", "inserted_at": now, "topic": "room", "event": "changed", "private": true,
				"payload": map[string]any{"ok": true},
			},
			ok: true, encoding: 1, body: []byte(`{"ok":true}`),
		},
		{
			name: "binary wins over json",
			row: map[string]any{
				"id": "message-2", "inserted_at": now, "topic": "room", "event": "changed", "private": false,
				"payload": map[string]any{"ignored": true}, "binary_payload": []byte{},
			},
			ok: true, encoding: 0, body: []byte{},
		},
		{
			name: "native json text is preserved",
			row: map[string]any{
				"id": "message-3", "inserted_at": now, "topic": "room", "event": "changed", "private": false,
				"payload": `{"ok": true}`,
			},
			ok: true, encoding: 1, body: []byte(`{"ok": true}`),
		},
		{name: "database null payload", row: map[string]any{"id": "message-null", "inserted_at": now, "topic": "room", "event": "changed", "private": false, "payload": nil}, ok: false},
		{name: "missing id", row: map[string]any{"inserted_at": now, "topic": "room", "event": "changed", "private": false, "payload": map[string]any{}}, ok: false},
		{name: "missing payload", row: map[string]any{"id": "message-4", "inserted_at": now, "topic": "room", "event": "changed", "private": false}, ok: false},
		{name: "wrong private type", row: map[string]any{"id": "message-5", "inserted_at": now, "topic": "room", "event": "changed", "private": "false", "payload": map[string]any{}}, ok: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			message, ok := parseDatabaseBroadcast(test.row)
			if ok != test.ok {
				t.Fatalf("ok=%v want=%v message=%#v", ok, test.ok, message)
			}
			if !ok {
				return
			}
			if message.encoding != test.encoding || !bytes.Equal(message.body, test.body) {
				t.Fatalf("encoding/body=(%d,%q) want=(%d,%q)", message.encoding, message.body, test.encoding, test.body)
			}
		})
	}
}

func TestDatabaseBroadcastAdmission(t *testing.T) {
	s := &Server{metric: metrics.New("test"), limits: newTenantLimits(), dedupe: map[string]time.Time{}}
	tenantConfig := tenant.Tenant{ExternalID: "tenant-one", MaxEventsPerSecond: 100, MaxPayloadSizeInKB: 1}
	base := cdc.Change{Schema: "realtime", Table: "messages", EventType: "INSERT"}
	base.New = map[string]any{
		"id": "accepted", "inserted_at": time.Now(), "topic": "room", "event": "changed", "private": false,
		"payload": map[string]any{"ok": true},
	}
	if !s.admitCDCChange(tenantConfig, base) {
		t.Fatal("valid database Broadcast was rejected")
	}
	if s.admitCDCChange(tenantConfig, base) {
		t.Fatal("duplicate database Broadcast was admitted")
	}

	oversized := base
	oversized.New = map[string]any{
		"id": "oversized", "inserted_at": time.Now(), "topic": "room", "event": "changed", "private": false,
		"payload": map[string]any{"value": string(bytes.Repeat([]byte{'x'}, 1600))},
	}
	if s.admitCDCChange(tenantConfig, oversized) {
		t.Fatal("oversized database Broadcast was admitted")
	}

	ordinaryChange := cdc.Change{Schema: "public", Table: "items", EventType: "INSERT"}
	if !s.admitCDCChange(tenantConfig, ordinaryChange) {
		t.Fatal("ordinary postgres change was intercepted by database Broadcast admission")
	}
}
