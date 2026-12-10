package server

import (
	"bytes"
	"errors"
	"testing"

	"github.com/supabase-community/go-realtime/internal/config"
	"github.com/supabase-community/go-realtime/internal/store"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

func TestControlRPCPayloadEncryptionAndAuthentication(t *testing.T) {
	s := &Server{cfg: config.Config{DBEncryptionKey: "1234567890123456"}}
	plain := []byte(`{"jwt_secret":"must-not-be-persisted"}`)
	aad := controlAAD("control_request", "request-one", "node-a")
	sealed, err := s.sealControlPayload(plain, aad)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed, []byte("must-not-be-persisted")) {
		t.Fatal("control RPC secret remained visible in ciphertext")
	}
	opened, err := s.openControlPayload(sealed, aad)
	if err != nil || !bytes.Equal(opened, plain) {
		t.Fatalf("control RPC payload round trip: opened=%q err=%v", opened, err)
	}
	if _, err = s.openControlPayload(sealed, controlAAD("control_request", "request-one", "node-b")); err == nil {
		t.Fatal("target substitution was not rejected")
	}
	sealed[len(sealed)-1] ^= 1
	if _, err = s.openControlPayload(sealed, aad); err == nil {
		t.Fatal("ciphertext modification was not rejected")
	}
}

func TestControlTenantPrivateRoundTrip(t *testing.T) {
	secret := "secret"
	original := tenant.Tenant{
		ExternalID: "tenant", JWTSecret: &secret, JWTJWKS: map[string]any{"keys": []any{}},
		PostgresCDCDefault: "postgres_cdc_rls", MaxPresenceEventsPerSecond: 123,
		MaxPayloadSizeInKB: 456, MaxBytesPerSecond: 789, Suspend: true, MigrationsRan: 76,
		BroadcastAdapter: "gen_rpc", FeatureFlags: map[string]any{"enabled": true},
	}
	publicShape := original
	publicShape.JWTSecret = nil
	publicShape.JWTJWKS = nil
	publicShape.PostgresCDCDefault = ""
	publicShape.MaxPresenceEventsPerSecond = 0
	publicShape.MaxPayloadSizeInKB = 0
	publicShape.MaxBytesPerSecond = 0
	publicShape.Suspend = false
	publicShape.MigrationsRan = 0
	publicShape.BroadcastAdapter = ""
	publicShape.FeatureFlags = nil
	restored := restoreControlTenant(publicShape, controlTenantPrivateFrom(original))
	if restored.JWTSecret == nil || *restored.JWTSecret != secret || restored.MaxPresenceEventsPerSecond != 123 || restored.MaxPayloadSizeInKB != 456 || restored.MaxBytesPerSecond != 789 || !restored.Suspend || restored.MigrationsRan != 76 || restored.BroadcastAdapter != "gen_rpc" || restored.FeatureFlags["enabled"] != true {
		t.Fatalf("private tenant fields were not restored: %#v", restored)
	}
}

func TestControlRPCNotFoundErrorIdentity(t *testing.T) {
	err := (controlRPCResponse{Error: "missing", ErrorCode: "not_found"}).responseError()
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("not-found identity was lost: %v", err)
	}
}
