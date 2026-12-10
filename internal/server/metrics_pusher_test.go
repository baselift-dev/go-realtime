package server

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/supabase-community/go-realtime/internal/config"
	"github.com/supabase-community/go-realtime/internal/hub"
	"github.com/supabase-community/go-realtime/internal/metrics"
)

func TestMetricsPusherTransportAndScopes(t *testing.T) {
	bodies := make(chan string, 2)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("content-type") != "text/plain" || r.Header.Get("content-encoding") != "gzip" {
			t.Errorf("unexpected request: method=%s content-type=%q encoding=%q", r.Method, r.Header.Get("content-type"), r.Header.Get("content-encoding"))
		}
		user, password, ok := r.BasicAuth()
		if !ok || user != "realtime" || password != "push-secret" {
			t.Errorf("unexpected Basic Auth: ok=%v user=%q password=%q", ok, user, password)
		}
		labels := r.URL.Query()["extra_label"]
		sort.Strings(labels)
		if len(labels) != 2 || labels[0] != "cluster=test" || labels[1] != "region=local" {
			t.Errorf("unexpected extra labels: %#v", labels)
		}
		reader, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Errorf("open gzip body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			t.Errorf("read gzip body: %v", err)
		}
		bodies <- string(body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer provider.Close()

	metric := metrics.New("local")
	metric.ConnectionOpened("tenant-one")
	metric.RecordEvent("tenant-one")
	s := &Server{
		cfg: config.Config{
			MetricsPusherURL:         provider.URL,
			MetricsPusherUser:        "realtime",
			MetricsPusherAuth:        "push-secret",
			MetricsPusherCompress:    true,
			MetricsPusherExtraLabels: []string{"region=local", "cluster=test"},
			MetricsPusherTimeout:     time.Second,
		},
		metric:  metric,
		hub:     hub.New(),
		clients: map[string]*client{},
	}
	if err := s.pushMetricsOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	first, second := <-bodies, <-bodies
	if strings.Contains(first, `tenant="tenant-one"`) == strings.Contains(second, `tenant="tenant-one"`) {
		t.Fatalf("expected exactly one tenant-scoped payload:\n--- first ---\n%s\n--- second ---\n%s", first, second)
	}
	combined := first + second
	if !strings.Contains(combined, "realtime_channel_global_events") || !strings.Contains(combined, "realtime_channel_events") {
		t.Fatalf("pushed scopes missing expected metrics:\n%s", combined)
	}
}

func TestMetricsPusherRejectsNonSuccess(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer provider.Close()
	s := &Server{cfg: config.Config{MetricsPusherURL: provider.URL, MetricsPusherTimeout: time.Second}}
	if err := s.pushMetricsPayload(context.Background(), []byte("metric 1\n")); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected HTTP status error, got %v", err)
	}
}
