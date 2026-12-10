package hub

import (
	"encoding/json"
	"fmt"
	"sync"

	"github.com/google/uuid"
	"github.com/supabase-community/go-realtime/internal/protocol"
)

type Delivery struct {
	Text   *protocol.Frame
	Binary []byte
}

type SendFunc func(Delivery) bool

type Subscription struct {
	ID              string
	ClientID        string
	JoinRef         any
	TenantID        string
	Topic           string
	Channel         string
	Private         bool
	SelfBroadcast   bool
	AckBroadcast    bool
	PresenceEnabled bool
	PresenceKey     string
	PresenceRef     string
	PresencePayload map[string]any
	Send            SendFunc
}

type Hub struct {
	mu     sync.RWMutex
	topics map[string]map[string]*Subscription
	remote map[string]map[string]*Subscription
}

func New() *Hub {
	return &Hub{topics: map[string]map[string]*Subscription{}, remote: map[string]map[string]*Subscription{}}
}

func (h *Hub) key(s *Subscription) string {
	visibility := "public"
	if s.Private {
		visibility = "private"
	}
	return s.TenantID + "\x00" + visibility + "\x00" + s.Channel
}

func (h *Hub) Join(s *Subscription) map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	k := h.key(s)
	if h.topics[k] == nil {
		h.topics[k] = map[string]*Subscription{}
	}
	h.topics[k][s.ID] = s
	return presenceState(h.topics[k], h.remote[k])
}

func (h *Hub) Leave(s *Subscription) {
	var deliveries []textTarget
	var diff map[string]any
	h.mu.Lock()
	k := h.key(s)
	members := h.topics[k]
	if members != nil {
		old := members[s.ID]
		delete(members, s.ID)
		if old != nil && old.PresencePayload != nil {
			diff = presenceDiff(old, false)
			for _, member := range members {
				if member.PresenceEnabled {
					deliveries = append(deliveries, target(member))
				}
			}
		}
		if len(members) == 0 {
			delete(h.topics, k)
		}
	}
	h.mu.Unlock()
	if diff != nil {
		deliverMessage(deliveries, "presence_diff", diff)
	}
}

func (h *Hub) LeaveClient(clientID string) {
	h.mu.RLock()
	var subs []*Subscription
	for _, members := range h.topics {
		for _, s := range members {
			if s.ClientID == clientID {
				subs = append(subs, s)
			}
		}
	}
	h.mu.RUnlock()
	for _, s := range subs {
		h.Leave(s)
	}
}

func (h *Hub) Broadcast(sender *Subscription, payload any) int {
	h.mu.RLock()
	members := h.topics[h.key(sender)]
	targets := make([]textTarget, 0, len(members))
	for _, member := range members {
		if member.ID == sender.ID && !sender.SelfBroadcast {
			continue
		}
		targets = append(targets, target(member))
	}
	h.mu.RUnlock()
	return deliverMessage(targets, "broadcast", payload)
}

func (h *Hub) UserBroadcast(sender *Subscription, event string, encoding byte, metadata, payload []byte) (int, error) {
	h.mu.RLock()
	members := h.topics[h.key(sender)]
	targets := make([]struct {
		topic string
		send  SendFunc
	}, 0, len(members))
	for _, member := range members {
		if member.ID == sender.ID && !sender.SelfBroadcast {
			continue
		}
		targets = append(targets, struct {
			topic string
			send  SendFunc
		}{member.Topic, member.Send})
	}
	h.mu.RUnlock()
	n := 0
	for _, target := range targets {
		frame, err := protocol.EncodeUserBroadcast(target.topic, event, encoding, metadata, payload)
		if err != nil {
			return n, err
		}
		if target.send(Delivery{Binary: frame}) {
			n++
		}
	}
	return n, nil
}

func (h *Hub) RawBroadcast(sender *Subscription, frame []byte) int {
	h.mu.RLock()
	members := h.topics[h.key(sender)]
	targets := make([]SendFunc, 0, len(members))
	for _, member := range members {
		if member.ID == sender.ID && !sender.SelfBroadcast {
			continue
		}
		targets = append(targets, member.Send)
	}
	h.mu.RUnlock()
	n := 0
	for _, send := range targets {
		if send(Delivery{Binary: append([]byte(nil), frame...)}) {
			n++
		}
	}
	return n
}

func (h *Hub) RawBroadcastExternal(tenantID, channel string, private bool, frame []byte) int {
	template := &Subscription{TenantID: tenantID, Channel: channel, Private: private}
	h.mu.RLock()
	members := h.topics[h.key(template)]
	targets := make([]SendFunc, 0, len(members))
	for _, member := range members {
		targets = append(targets, member.Send)
	}
	h.mu.RUnlock()
	n := 0
	for _, send := range targets {
		if send(Delivery{Binary: append([]byte(nil), frame...)}) {
			n++
		}
	}
	return n
}

func (h *Hub) BroadcastExternal(tenantID, channel string, private bool, payload any) int {
	template := &Subscription{TenantID: tenantID, Channel: channel, Private: private}
	h.mu.RLock()
	members := h.topics[h.key(template)]
	targets := make([]struct {
		topic string
		send  SendFunc
	}, 0, len(members))
	for _, member := range members {
		targets = append(targets, struct {
			topic string
			send  SendFunc
		}{member.Topic, member.Send})
	}
	h.mu.RUnlock()
	n := 0
	for _, target := range targets {
		f := protocol.Message(target.topic, "broadcast", payload)
		if target.send(Delivery{Text: &f}) {
			n++
		}
	}
	return n
}

func (h *Hub) BroadcastExternalBinary(tenantID, channel string, private bool, event string, encoding byte, metadata, payload []byte) (int, error) {
	template := &Subscription{TenantID: tenantID, Channel: channel, Private: private}
	h.mu.RLock()
	members := h.topics[h.key(template)]
	targets := make([]struct {
		topic string
		send  SendFunc
	}, 0, len(members))
	for _, member := range members {
		targets = append(targets, struct {
			topic string
			send  SendFunc
		}{member.Topic, member.Send})
	}
	h.mu.RUnlock()
	n := 0
	for _, target := range targets {
		frame, err := protocol.EncodeUserBroadcast(target.topic, event, encoding, metadata, payload)
		if err != nil {
			return n, err
		}
		if target.send(Delivery{Binary: frame}) {
			n++
		}
	}
	return n, nil
}

func (h *Hub) Track(s *Subscription, payload map[string]any) {
	var targets []textTarget
	h.mu.Lock()
	members := h.topics[h.key(s)]
	if members == nil {
		h.mu.Unlock()
		return
	}
	current := members[s.ID]
	if current == nil {
		h.mu.Unlock()
		return
	}
	if current.PresenceRef == "" {
		current.PresenceRef = uuid.NewString()
	}
	current.PresencePayload = clone(payload)
	current.PresenceEnabled = true
	diff := presenceDiff(current, true)
	for _, member := range members {
		if member.PresenceEnabled {
			targets = append(targets, target(member))
		}
	}
	h.mu.Unlock()
	deliverMessage(targets, "presence_diff", diff)
}

func (h *Hub) Untrack(s *Subscription) {
	var targets []textTarget
	h.mu.Lock()
	members := h.topics[h.key(s)]
	current := members[s.ID]
	if current == nil || current.PresencePayload == nil {
		h.mu.Unlock()
		return
	}
	diff := presenceDiff(current, false)
	current.PresencePayload = nil
	for _, member := range members {
		if member.PresenceEnabled {
			targets = append(targets, target(member))
		}
	}
	h.mu.Unlock()
	deliverMessage(targets, "presence_diff", diff)
}

func (h *Hub) PresenceState(s *Subscription) map[string]any {
	h.mu.RLock()
	defer h.mu.RUnlock()
	k := h.key(s)
	return presenceState(h.topics[k], h.remote[k])
}

func (h *Hub) PresenceSnapshot(s *Subscription) (key, ref string, payload map[string]any, ok bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	current := h.topics[h.key(s)][s.ID]
	if current == nil || current.PresencePayload == nil {
		return "", "", nil, false
	}
	return current.PresenceKey, current.PresenceRef, clone(current.PresencePayload), true
}

func (h *Hub) TrackRemote(id, tenantID, channel string, private bool, presenceKey, presenceRef string, payload map[string]any) {
	template := &Subscription{ID: id, TenantID: tenantID, Channel: channel, Topic: "realtime:" + channel, Private: private, PresenceKey: presenceKey, PresenceRef: presenceRef, PresencePayload: clone(payload)}
	var targets []textTarget
	h.mu.Lock()
	k := h.key(template)
	if h.remote[k] == nil {
		h.remote[k] = map[string]*Subscription{}
	}
	previous := h.remote[k][id]
	h.remote[k][id] = template
	for _, member := range h.topics[k] {
		if member.PresenceEnabled {
			targets = append(targets, target(member))
		}
	}
	h.mu.Unlock()
	if previous != nil {
		deliverMessage(targets, "presence_diff", presenceDiff(previous, false))
	}
	deliverMessage(targets, "presence_diff", presenceDiff(template, true))
}

func (h *Hub) UntrackRemote(id, tenantID, channel string, private bool) {
	template := &Subscription{ID: id, TenantID: tenantID, Channel: channel, Topic: "realtime:" + channel, Private: private}
	var targets []textTarget
	h.mu.Lock()
	k := h.key(template)
	current := h.remote[k][id]
	if current != nil {
		delete(h.remote[k], id)
		if len(h.remote[k]) == 0 {
			delete(h.remote, k)
		}
		for _, member := range h.topics[k] {
			if member.PresenceEnabled {
				targets = append(targets, target(member))
			}
		}
	}
	h.mu.Unlock()
	if current != nil {
		deliverMessage(targets, "presence_diff", presenceDiff(current, false))
	}
}

func (h *Hub) DisconnectTenant(tenantID string, message string) {
	h.mu.RLock()
	var targets []struct {
		topic   string
		joinRef any
		send    SendFunc
	}
	for _, members := range h.topics {
		for _, s := range members {
			if s.TenantID == tenantID {
				targets = append(targets, struct {
					topic   string
					joinRef any
					send    SendFunc
				}{s.Topic, s.JoinRef, s.Send})
			}
		}
	}
	h.mu.RUnlock()
	for _, target := range targets {
		f := protocol.Message(target.topic, "system", map[string]any{"extension": "system", "status": "ok", "message": message})
		f.JoinRef = target.joinRef
		target.send(Delivery{Text: &f})
	}
}

func (h *Hub) Counts() (connections, channels int) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	clients := map[string]struct{}{}
	for _, members := range h.topics {
		channels += len(members)
		for _, s := range members {
			clients[s.ClientID] = struct{}{}
		}
	}
	return len(clients), channels
}

func presenceState(groups ...map[string]*Subscription) map[string]any {
	out := map[string]any{}
	grouped := map[string][]map[string]any{}
	for _, members := range groups {
		for _, s := range members {
			if s.PresencePayload == nil {
				continue
			}
			meta := clone(s.PresencePayload)
			meta["phx_ref"] = s.PresenceRef
			grouped[s.PresenceKey] = append(grouped[s.PresenceKey], meta)
		}
	}
	for key, metas := range grouped {
		out[key] = map[string]any{"metas": metas}
	}
	return out
}

func presenceDiff(s *Subscription, join bool) map[string]any {
	meta := clone(s.PresencePayload)
	meta["phx_ref"] = s.PresenceRef
	entry := map[string]any{s.PresenceKey: map[string]any{"metas": []map[string]any{meta}}}
	empty := map[string]any{}
	if join {
		return map[string]any{"joins": entry, "leaves": empty}
	}
	return map[string]any{"joins": empty, "leaves": entry}
}

func clone(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

type textTarget struct {
	topic string
	send  SendFunc
}

func target(subscription *Subscription) textTarget {
	return textTarget{topic: subscription.Topic, send: subscription.Send}
}

func deliverMessage(targets []textTarget, event string, payload any) int {
	n := 0
	for _, target := range targets {
		f := protocol.Message(target.topic, event, payload)
		if target.send(Delivery{Text: &f}) {
			n++
		}
	}
	return n
}

func PresenceKey(v any) string {
	if v == nil || fmt.Sprint(v) == "" {
		return uuid.NewString()
	}
	if s, ok := v.(string); ok {
		return s
	}
	b, _ := json.Marshal(v)
	return string(b)
}
