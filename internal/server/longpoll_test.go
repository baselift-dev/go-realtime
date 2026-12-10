package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/supabase-community/go-realtime/internal/hub"
	"github.com/supabase-community/go-realtime/internal/metrics"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

func TestPollLongPollResultReturnsGoneWhenDeliveryQueueCloses(t *testing.T) {
	s := &Server{
		metric:   metrics.New("test"),
		longPoll: map[string]*longPollSession{},
	}
	client := &client{
		server: s,
		tenant: tenant.Tenant{ExternalID: "tenant-test"},
		send:   make(chan hub.Delivery),
		done:   make(chan struct{}),
	}
	token := "test-token"
	session := &longPollSession{token: token, client: client}
	s.longPoll[token] = session
	close(client.send)

	result := s.pollLongPollResult(context.Background(), session)
	if result.Status != 410 {
		t.Fatalf("closed delivery queue status = %d, want 410", result.Status)
	}
	if _, ok := s.longPoll[token]; ok {
		t.Fatal("closed delivery queue session was not removed")
	}
}

func TestWriteLongPollResultPreservesTokenAndMessages(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeLongPollResult(recorder, longPollResult{
		Status:   200,
		Token:    "tenant-node.token",
		Messages: []string{`["ref","ref","realtime:room","phx_reply",{"status":"ok"}]`},
	})
	if recorder.Code != 200 {
		t.Fatalf("HTTP status = %d, want 200", recorder.Code)
	}
	var payload struct {
		Status   int      `json:"status"`
		Token    string   `json:"token"`
		Messages []string `json:"messages"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Status != 200 || payload.Token != "tenant-node.token" || len(payload.Messages) != 1 {
		t.Fatalf("long-poll response = %#v", payload)
	}
}
