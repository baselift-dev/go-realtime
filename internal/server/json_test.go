package server

import (
	"net/http/httptest"
	"testing"
)

func TestWriteJSONDoesNotAppendNewline(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeJSON(recorder, 415, map[string]any{"error": "Unsupported"})
	if got, want := recorder.Body.String(), `{"error":"Unsupported"}`; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}
