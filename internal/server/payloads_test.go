package server

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestJoinFlexibleBooleansAndNilChanges(t *testing.T) {
	p, err := decodeJoin(json.RawMessage(`{"config":{"private":"True","broadcast":{"ack":"false","self":"TRUE"},"presence":{"enabled":"False","key":123},"postgres_changes":[{"event":"INSERT","schema":"public"}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	if !p.private() || p.ack() || !p.self() || p.presenceEnabled() {
		t.Fatalf("unexpected config %#v", p)
	}
	if len(p.changes()) != 1 || p.changes()[0].ID == 0 {
		t.Fatalf("missing subscription id: %#v", p.changes())
	}
}

func TestPostgresChangeIDsAreDeterministicAndParamSensitive(t *testing.T) {
	a, err := decodeJoin(json.RawMessage(`{"config":{"postgres_changes":[{"event":"INSERT","schema":"public","table":"items"},{"event":"INSERT","schema":"public","table":"items"},{"event":"UPDATE","schema":"public","table":"items"}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	changes := a.changes()
	if changes[0].ID != changes[1].ID || changes[0].ID == changes[2].ID {
		t.Fatalf("unexpected IDs: %#v", changes)
	}
}
func TestJoinInvalidFlexibleBoolean(t *testing.T) {
	if _, err := decodeJoin(json.RawMessage(`{"config":{"private":"yes"}}`)); err == nil {
		t.Fatal("expected validation error")
	}
}
func TestJoinMissingConfig(t *testing.T) {
	p, err := decodeJoin(json.RawMessage(`{}`))
	if err != nil || p.private() || p.presenceEnabled() {
		t.Fatalf("%v %#v", err, p)
	}
}

func TestReplayValidation(t *testing.T) {
	valid, err := decodeJoin(json.RawMessage(`{"config":{"broadcast":{"replay":{"since":123}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if valid.Config.Broadcast.Replay.Since != 123 || valid.Config.Broadcast.Replay.Limit != 25 {
		t.Fatalf("unexpected replay defaults: %#v", valid.Config.Broadcast.Replay)
	}
	for _, raw := range []string{
		`{"config":{"broadcast":{"replay":{}}}}`,
		`{"config":{"broadcast":{"replay":{"since":"bad"}}}}`,
		`{"config":{"broadcast":{"replay":{"since":123,"limit":"bad"}}}}`,
	} {
		if _, err := decodeJoin(json.RawMessage(raw)); !errors.Is(err, errInvalidReplay) {
			t.Fatalf("expected invalid replay for %s, got %v", raw, err)
		}
	}
}
