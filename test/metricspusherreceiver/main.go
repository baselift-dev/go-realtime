package main

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"sort"
	"sync"
)

type receiver struct {
	mu      sync.Mutex
	pushes  int
	invalid []string
	nonzero bool
}

func main() {
	r := &receiver{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /push", r.push)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /ready", r.ready)
	log.Fatal(http.ListenAndServe(":18080", mux))
}

func (r *receiver) push(w http.ResponseWriter, request *http.Request) {
	problems := []string{}
	user, password, ok := request.BasicAuth()
	if !ok || user != "realtime" || password != "docker-secret" {
		problems = append(problems, "basic_auth")
	}
	labels := request.URL.Query()["extra_label"]
	sort.Strings(labels)
	if len(labels) != 2 || labels[0] != "cluster=docker" || labels[1] != "region=local" {
		problems = append(problems, "extra_labels")
	}
	if request.Header.Get("content-type") != "text/plain" || request.Header.Get("content-encoding") != "gzip" {
		problems = append(problems, "headers")
	}
	reader, err := gzip.NewReader(request.Body)
	if err != nil {
		problems = append(problems, "gzip")
	} else {
		body, readErr := io.ReadAll(reader)
		reader.Close()
		if readErr != nil {
			problems = append(problems, "body")
		}
		r.mu.Lock()
		r.nonzero = r.nonzero || len(body) > 0
		r.mu.Unlock()
	}
	r.mu.Lock()
	r.pushes++
	r.invalid = append(r.invalid, problems...)
	r.mu.Unlock()
	if len(problems) > 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (r *receiver) ready(w http.ResponseWriter, _ *http.Request) {
	r.mu.Lock()
	result := struct {
		Pushes  int      `json:"pushes"`
		Invalid []string `json:"invalid"`
		Nonzero bool     `json:"nonzero"`
	}{Pushes: r.pushes, Invalid: append([]string(nil), r.invalid...), Nonzero: r.nonzero}
	r.mu.Unlock()
	w.Header().Set("content-type", "application/json")
	if result.Pushes < 2 || len(result.Invalid) > 0 || !result.Nonzero {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(result)
}
