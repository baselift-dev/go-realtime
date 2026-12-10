package main

import (
	"fmt"
	"testing"

	"github.com/coder/websocket"
)

func TestDecodeWireFramePreservesBigInteger(t *testing.T) {
	frame, ok := decodeWireFrame(websocket.MessageText, []byte(`["1","1","realtime:test","postgres_changes",{"data":{"record":{"id":1758340000123456789}}}]`))
	if !ok {
		t.Fatal("frame was not decoded")
	}
	data, _ := frame.Payload["data"].(map[string]any)
	record, _ := data["record"].(map[string]any)
	if got := fmt.Sprint(record["id"]); got != "1758340000123456789" {
		t.Fatalf("id = %q, want exact bigint", got)
	}
}

func TestMissingCDCIDsReportsExactCommittedGaps(t *testing.T) {
	missing := missingCDCIDs(
		[]string{"101", "102", "103"},
		map[string]int{"101": 1, "103": 2},
	)
	if len(missing) != 1 || missing[0] != "102" {
		t.Fatalf("missingCDCIDs() = %v, want [102]", missing)
	}
}
