package server

import (
	"encoding/json"
	"testing"

	"github.com/supabase-community/go-realtime/internal/cdc"
)

func TestDecodeExactJSONPreservesPostgresBigint(t *testing.T) {
	const id = "1789893175368546374"
	var changes []cdc.Change
	if err := decodeExactJSON([]byte(`[{"schema":"public","table":"items","type":"INSERT","record":{"id":`+id+`}}]`), &changes); err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 {
		t.Fatalf("changes = %d", len(changes))
	}
	value, ok := changes[0].New["id"].(json.Number)
	if !ok || value.String() != id {
		t.Fatalf("id = %#v, want exact json.Number %s", changes[0].New["id"], id)
	}
}
