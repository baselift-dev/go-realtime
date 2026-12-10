package main

import (
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"
)

const expectedParentSpanID = "b7ad6b7169203331"

type receiverState struct {
	sync.Mutex
	Requests int      `json:"requests"`
	Spans    int      `json:"spans"`
	Matched  bool     `json:"matched"`
	Observed []string `json:"observed,omitempty"`
	Errors   []string `json:"errors,omitempty"`
}

func main() {
	state := &receiverState{}
	handler := http.NewServeMux()
	handler.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	handler.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		state.Lock()
		defer state.Unlock()
		w.Header().Set("content-type", "application/json")
		if !state.Matched || len(state.Errors) != 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(state)
	})
	handler.HandleFunc("POST /v1/traces", func(w http.ResponseWriter, r *http.Request) {
		state.Lock()
		state.Requests++
		state.Unlock()
		if r.Header.Get("authorization") != "Bearer otel-secret" || r.Header.Get("x-test") != "go-realtime" {
			state.addError("OTLP headers were not decoded and forwarded")
		}
		var body io.Reader = r.Body
		if r.Header.Get("content-encoding") == "gzip" {
			reader, err := gzip.NewReader(r.Body)
			if err != nil {
				state.addError("invalid gzip body: " + err.Error())
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			defer reader.Close()
			body = reader
		}
		raw, err := io.ReadAll(body)
		if err != nil {
			state.addError("read body: " + err.Error())
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		request := &collectortrace.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(raw, request); err != nil {
			state.addError("decode protobuf: " + err.Error())
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, resourceSpans := range request.ResourceSpans {
			resource := attributes(resourceSpans.Resource.GetAttributes())
			for _, scopeSpans := range resourceSpans.ScopeSpans {
				for _, span := range scopeSpans.Spans {
					state.Lock()
					state.Spans++
					state.Unlock()
					attrs := attributes(span.Attributes)
					state.Lock()
					if len(state.Observed) < 20 {
						state.Observed = append(state.Observed, fmt.Sprintf("name=%q external_id=%q request_id=%q route=%q parent=%s", span.Name, attrs["external_id"], attrs["request_id"], attrs["http.route"], hex.EncodeToString(span.ParentSpanId)))
					}
					state.Unlock()
					if span.Name == "GET /api/ping" && attrs["external_id"] == "otel-tenant" {
						if resource["service.name"] != "realtime" {
							state.addError("service.name resource missing")
						}
						if attrs["request_id"] != "otel-baggage-request-1" {
							state.addError("request_id span attribute missing")
						}
						if attrs["http.route"] != "GET /api/ping" {
							state.addError("http.route span attribute missing")
						}
						if hex.EncodeToString(span.ParentSpanId) != expectedParentSpanID {
							state.addError("traceparent parent span was not propagated")
						}
						state.Lock()
						state.Matched = true
						state.Unlock()
					}
				}
			}
		}
		w.Header().Set("content-type", "application/x-protobuf")
		_, _ = w.Write([]byte{})
	})
	log.Fatal(http.ListenAndServe(":18081", handler))
}

func (s *receiverState) addError(message string) {
	s.Lock()
	defer s.Unlock()
	for _, existing := range s.Errors {
		if existing == message {
			return
		}
	}
	s.Errors = append(s.Errors, message)
}

func attributes(values []*common.KeyValue) map[string]string {
	result := make(map[string]string, len(values))
	for _, value := range values {
		if value.Value == nil {
			continue
		}
		result[value.Key] = strings.TrimSpace(value.Value.GetStringValue())
	}
	return result
}
