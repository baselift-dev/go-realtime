package observability

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
)

func TestEncodeBERTUsesExternalTermAndBERTDictionary(t *testing.T) {
	raw, err := encodeBERT(map[string]any{"enabled": true, "items": []any{"one", int64(2)}})
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) < 10 || raw[0] != etfVersion || !bytes.Contains(raw, []byte("bert")) || !bytes.Contains(raw, []byte("dict")) || !bytes.Contains(raw, []byte("enabled")) {
		t.Fatalf("unexpected BERT payload: %v", raw)
	}
}

func TestLogflareHandlerPostsNativeEndpointAndShape(t *testing.T) {
	received := make(chan []byte, 1)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != logflarePath || r.Header.Get("x-api-key") != "api-key" || r.Header.Get("content-type") != "application/bert" {
			t.Errorf("unexpected request path=%s headers=%v", r.URL.Path, r.Header)
		}
		raw, _ := io.ReadAll(r.Body)
		received <- raw
		w.WriteHeader(http.StatusOK)
	}))
	defer provider.Close()

	core := newLogflareCore(provider.URL, "api-key", "source-id", 1, time.Hour)
	handler := &logflareHandler{core: core, level: slog.LevelInfo}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanContext)
	record := slog.NewRecord(time.Unix(1, 0), slog.LevelInfo, "hello-logflare", 0)
	record.Add("project", "tenant-one", "measurements", map[string]any{"sum": 3})
	if err := handler.Handle(ctx, record); err != nil {
		t.Fatal(err)
	}
	select {
	case raw := <-received:
		for _, expected := range []string{"batch", "source", "source-id", "hello-logflare", "tenant-one", "trace_id", "span_id", "measurements"} {
			if !bytes.Contains(raw, []byte(expected)) {
				t.Fatalf("BERT payload missing %q: %v", expected, raw)
			}
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Logflare request was not sent")
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := core.shutdown(shutdownCtx); err != nil {
		t.Fatal(err)
	}
}
