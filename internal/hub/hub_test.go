package hub

import (
	"encoding/json"
	"testing"
)

func TestTenantAndVisibilityIsolation(t *testing.T) {
	h := New()
	received := map[string]int{}
	mk := func(id, tenant string, private, self bool) *Subscription {
		return &Subscription{ID: id, ClientID: id, TenantID: tenant, Topic: "realtime:room", Channel: "room", Private: private, SelfBroadcast: self, Send: func(Delivery) bool { received[id]++; return true }}
	}
	sender := mk("s", "a", false, false)
	peer := mk("p", "a", false, false)
	otherTenant := mk("t", "b", false, false)
	private := mk("x", "a", true, false)
	h.Join(sender)
	h.Join(peer)
	h.Join(otherTenant)
	h.Join(private)
	h.Broadcast(sender, map[string]any{"x": 1})
	if received["s"] != 0 || received["p"] != 1 || received["t"] != 0 || received["x"] != 0 {
		t.Fatalf("isolation failed: %#v", received)
	}
}

func TestPresenceStateDiffAndLeave(t *testing.T) {
	h := New()
	events := []string{}
	s := &Subscription{ID: "s", ClientID: "c", TenantID: "a", Topic: "realtime:r", Channel: "r", PresenceEnabled: true, PresenceKey: "user", Send: func(d Delivery) bool {
		if d.Text != nil {
			events = append(events, d.Text.Event)
		}
		return true
	}}
	h.Join(s)
	h.Track(s, map[string]any{"name": "Ada"})
	state := h.PresenceState(s)
	raw, _ := json.Marshal(state)
	if string(raw) == "{}" {
		t.Fatal("expected presence state")
	}
	h.Untrack(s)
	if len(events) != 2 || events[0] != "presence_diff" || events[1] != "presence_diff" {
		t.Fatalf("events %v", events)
	}
}
