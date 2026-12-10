package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"sync"
)

type state struct {
	sync.Mutex
	Requests   int      `json:"requests"`
	SawRequest bool     `json:"saw_request"`
	SawBilling bool     `json:"saw_billing"`
	Errors     []string `json:"errors,omitempty"`
}

func main() {
	result := &state{}
	handler := http.NewServeMux()
	handler.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	handler.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		result.Lock()
		defer result.Unlock()
		w.Header().Set("content-type", "application/json")
		if !result.SawRequest || !result.SawBilling || len(result.Errors) != 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(result)
	})
	handler.HandleFunc("POST /logs/elixir/logger", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		result.Lock()
		defer result.Unlock()
		result.Requests++
		if r.Header.Get("x-api-key") != "logflare-secret" {
			result.Errors = append(result.Errors, "x-api-key mismatch")
		}
		if r.Header.Get("content-type") != "application/bert" {
			result.Errors = append(result.Errors, "content-type mismatch")
		}
		if len(raw) == 0 || raw[0] != 131 {
			result.Errors = append(result.Errors, "not Erlang external-term format")
		}
		required := [][]byte{[]byte("bert"), []byte("dict"), []byte("batch"), []byte("source"), []byte("source-id")}
		for _, value := range required {
			if !bytes.Contains(raw, value) {
				result.Errors = append(result.Errors, "BERT envelope missing "+string(value))
			}
		}
		if bytes.Contains(raw, []byte("request completed")) && bytes.Contains(raw, []byte("request_id")) && bytes.Contains(raw, []byte("route")) {
			result.SawRequest = true
		}
		if bytes.Contains(raw, []byte("Billing metrics: [:realtime, :connections]")) && bytes.Contains(raw, []byte("project")) && bytes.Contains(raw, []byte("measurements")) && bytes.Contains(raw, []byte("logflare-tenant")) {
			result.SawBilling = true
		}
		w.WriteHeader(http.StatusOK)
	})
	log.Fatal(http.ListenAndServe(":18082", handler))
}
