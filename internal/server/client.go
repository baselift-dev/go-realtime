package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/supabase-community/go-realtime/internal/auth"
	"github.com/supabase-community/go-realtime/internal/cluster"
	"github.com/supabase-community/go-realtime/internal/hub"
	"github.com/supabase-community/go-realtime/internal/protocol"
	"github.com/supabase-community/go-realtime/internal/tenant"
	"github.com/supabase-community/go-realtime/internal/tenantdb"
)

type client struct {
	id        string
	server    *Server
	conn      *websocket.Conn
	tenant    tenant.Tenant
	claims    auth.Claims
	token     string
	headers   map[string]string
	v1        bool
	send      chan hub.Delivery
	done      chan struct{}
	closed    atomic.Bool
	overflow  sync.Once
	heartbeat atomic.Int64
	mu        sync.RWMutex
	channels  map[string]*channel
}

type channel struct {
	sub           *hub.Subscription
	claims        auth.Claims
	token         string
	policies      tenantdb.Policies
	postgres      []postgresChange
	presenceLimit fixedWindow
	tokenTimer    *time.Timer
}

const channelTokenCheckInterval = 5 * time.Minute

func newClientID() string { return uuid.NewString() }

func newClient(s *Server, id string, c *websocket.Conn, t tenant.Tenant, token string, claims auth.Claims, headers map[string]string, v1 bool) *client {
	cl := &client{id: id, server: s, conn: c, tenant: t, token: token, claims: claims, headers: headers, v1: v1, send: make(chan hub.Delivery, s.cfg.WebsocketQueueSize), done: make(chan struct{}), channels: map[string]*channel{}}
	cl.heartbeat.Store(time.Now().UnixNano())
	return cl
}

func (c *client) enqueue(d hub.Delivery) bool {
	if c.closed.Load() {
		return false
	}
	select {
	case c.send <- d:
		return true
	default:
		c.server.metric.RecordError(c.tenant.ExternalID, "MessageQueueFull")
		c.overflow.Do(func() {
			// Once an outbound frame is dropped the socket can no longer provide an
			// ordered channel stream. Close it promptly so one non-reading client
			// cannot retain a full queue until the normal write timeout. CloseNow is
			// intentional: coder/websocket's graceful Close serializes behind the
			// blocked writer and can itself wait five seconds for this exact client.
			go c.conn.CloseNow()
		})
		return false
	}
}

func (c *client) writer(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-c.send:
			if !ok {
				return nil
			}
			var typ websocket.MessageType
			var data []byte
			var err error
			if d.Text != nil {
				typ = websocket.MessageText
				if c.v1 {
					data, err = protocol.EncodeTextV1(*d.Text)
				} else {
					data, err = protocol.EncodeText(*d.Text)
				}
			} else {
				typ = websocket.MessageBinary
				data = d.Binary
			}
			if err != nil {
				continue
			}
			writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err = c.conn.Write(writeCtx, typ, data)
			cancel()
			if err != nil {
				return err
			}
			c.server.metric.RecordOutput(c.tenant.ExternalID, len(data))
		}
	}
}

func (c *client) read(ctx context.Context) error {
	c.conn.SetReadLimit(c.server.cfg.MaxFrameBytes)
	for {
		typ, data, err := c.conn.Read(ctx)
		if err != nil {
			return err
		}
		c.server.metric.RecordInput(c.tenant.ExternalID, len(data))
		var f protocol.Frame
		switch typ {
		case websocket.MessageText:
			f, err = protocol.DecodeText(data)
		case websocket.MessageBinary:
			f, err = protocol.DecodeBinary(data)
		default:
			continue
		}
		if err != nil {
			c.server.metric.RecordError(c.tenant.ExternalID, "InvalidMessage")
			continue
		}
		c.server.metric.RecordEvent(c.tenant.ExternalID)
		c.handle(ctx, f)
	}
}

func (c *client) handle(ctx context.Context, f protocol.Frame) {
	if f.Topic == "phoenix" && f.Event == "heartbeat" {
		c.heartbeat.Store(time.Now().UnixNano())
		c.enqueue(hub.Delivery{Text: ptrFrame(protocol.Reply(f.JoinRef, f.Ref, f.Topic, "ok", map[string]any{}))})
		return
	}
	switch f.Event {
	case "phx_join":
		c.join(ctx, f)
	case "phx_leave":
		c.leave(f, true)
	case "broadcast":
		c.broadcast(ctx, f)
	case "presence":
		c.presence(ctx, f)
	case "access_token":
		c.refresh(ctx, f)
	}
}

func (c *client) monitorHeartbeat(ctx context.Context) {
	interval := c.server.cfg.HeartbeatTimeout / 3
	if interval < time.Second {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			last := time.Unix(0, c.heartbeat.Load())
			if time.Since(last) > c.server.cfg.HeartbeatTimeout {
				_ = c.conn.Close(websocket.StatusPolicyViolation, "heartbeat timeout")
				return
			}
		}
	}
}

func (c *client) join(ctx context.Context, f protocol.Frame) {
	if f.Topic == "realtime:" || len(f.Topic) < len("realtime:") {
		c.errorReply(f, "TopicNameRequired: You must provide a topic name")
		return
	}
	if len(f.Topic) < 9 || f.Topic[:9] != "realtime:" {
		c.errorReply(f, "unmatched topic")
		return
	}
	p, err := decodeJoin(f.Payload)
	if err != nil {
		c.server.metric.RecordError(c.tenant.ExternalID, "InvalidJoinPayload")
		if errors.Is(err, errInvalidReplay) {
			c.errorReply(f, "UnableToReplayMessages: Replay params are not valid")
			return
		}
		c.errorReply(f, "InvalidJoinPayload: "+err.Error())
		return
	}
	private := p.private()
	if c.tenant.PrivateOnly && !private {
		c.errorReply(f, "PrivateOnly: This project only allows private channels")
		return
	}
	if !c.server.allowRate(ctx, c.tenant.ExternalID, "joins", c.tenant.MaxJoinsPerSecond, 1, time.Second, c.server.limits.join(c.tenant.ExternalID)) {
		c.errorReply(f, "ClientJoinRateLimitReached: Too many joins per second")
		return
	}
	c.mu.RLock()
	channelCount := len(c.channels)
	c.mu.RUnlock()
	if channelCount >= c.tenant.MaxChannelsPerClient {
		c.errorReply(f, "ChannelRateLimitReached: Too many channels")
		return
	}
	token := c.token
	if p.AccessToken != nil && !isPublishable(*p.AccessToken) {
		token = *p.AccessToken
	} else if p.UserToken != nil {
		token = *p.UserToken
	}
	claims, err := auth.VerifyTenant(token, c.tenant.JWTSecret, c.tenant.JWTJWKS, c.server.cfg.JWTClaimValidators)
	if err != nil {
		c.errorReply(f, jwtJoinMessage(err))
		return
	}
	pol := tenantdb.Policies{BroadcastRead: true, BroadcastWrite: true, PresenceRead: true, PresenceWrite: true}
	presenceEnabled := p.presenceEnabled() || c.tenant.PresenceEnabled
	if private {
		pol, err = c.server.tenantDB.Authorize(ctx, c.tenant, f.Topic[9:], claims, c.headers, presenceEnabled)
		if err != nil {
			c.errorReply(f, privateJoinAuthorizationError(err))
			return
		}
		if !pol.BroadcastRead {
			c.errorReply(f, "You do not have permissions to read from this Channel topic: "+f.Topic[9:])
			return
		}
	}
	var replayed []tenantdb.StoredMessage
	if p.Config != nil && p.Config.Broadcast != nil && p.Config.Broadcast.Replay != nil {
		if !private {
			c.errorReply(f, "UnableToReplayMessages: Replay is not allowed for public channels")
			return
		}
		replayed, err = c.server.tenantDB.Replay(ctx, c.tenant, f.Topic[9:], p.Config.Broadcast.Replay.Since, p.Config.Broadcast.Replay.Limit)
		if err != nil {
			c.errorReply(f, "UnableToReplayMessages: "+err.Error())
			return
		}
	}
	sub := &hub.Subscription{ID: uuid.NewString(), ClientID: c.id, JoinRef: f.JoinRef, TenantID: c.tenant.ExternalID, Topic: f.Topic, Channel: f.Topic[9:], Private: private, SelfBroadcast: p.self(), AckBroadcast: p.ack(), PresenceEnabled: presenceEnabled, PresenceKey: hub.PresenceKey(p.presenceKey()), Send: c.enqueue}
	ch := &channel{sub: sub, claims: claims, token: token, policies: pol, postgres: p.changes()}
	c.mu.Lock()
	old := c.channels[f.Topic]
	c.channels[f.Topic] = ch
	c.mu.Unlock()
	if old != nil {
		closed := protocol.Message(f.Topic, "phx_close", map[string]any{})
		closed.JoinRef = old.sub.JoinRef
		closed.Ref = old.sub.JoinRef
		c.enqueue(hub.Delivery{Text: ptrFrame(closed)})
		c.publishPresenceUntrack(old.sub)
		c.server.unsubscribeCDC(c, old)
		c.server.hub.Leave(old.sub)
	}
	cdcErr := c.server.subscribeCDC(ctx, c, ch)
	state := c.server.hub.Join(sub)
	c.armTokenTimer(f.Topic, ch)
	response := map[string]any{"postgres_changes": ch.postgres}
	c.enqueue(hub.Delivery{Text: ptrFrame(protocol.Reply(f.JoinRef, f.Ref, f.Topic, "ok", response))})
	if presenceEnabled && (!private || pol.PresenceRead) {
		message := protocol.Message(f.Topic, "presence_state", state)
		message.JoinRef = sub.JoinRef
		c.enqueue(hub.Delivery{Text: ptrFrame(message)})
	}
	for _, message := range replayed {
		payload := map[string]any{"payload": message.Payload, "event": message.Event, "type": "broadcast", "meta": map[string]any{"replayed": true, "id": message.ID}}
		frame := protocol.Message(f.Topic, "broadcast", payload)
		frame.JoinRef = sub.JoinRef
		c.enqueue(hub.Delivery{Text: ptrFrame(frame)})
	}
	if cdcErr != nil {
		if len(ch.postgres) > 0 {
			c.system(f.Topic, "postgres_changes", "error", cdcErr.Error())
		}
	} else if len(ch.postgres) > 0 {
		c.system(f.Topic, "postgres_changes", "ok", "Subscribed to PostgreSQL")
	}
	c.server.metric.RecordJoin(c.tenant.ExternalID)
	c.server.updateGauges()
}

func (c *client) leave(f protocol.Frame, reply bool) {
	c.mu.Lock()
	ch := c.channels[f.Topic]
	delete(c.channels, f.Topic)
	if ch != nil && ch.tokenTimer != nil {
		ch.tokenTimer.Stop()
		ch.tokenTimer = nil
	}
	c.mu.Unlock()
	if ch != nil {
		c.publishPresenceUntrack(ch.sub)
		c.server.unsubscribeCDC(c, ch)
		c.server.hub.Leave(ch.sub)
	}
	if reply {
		c.enqueue(hub.Delivery{Text: ptrFrame(protocol.Reply(f.JoinRef, f.Ref, f.Topic, "ok", map[string]any{}))})
		if ch != nil {
			closed := protocol.Message(f.Topic, "phx_close", map[string]any{})
			closed.JoinRef = ch.sub.JoinRef
			closed.Ref = ch.sub.JoinRef
			c.enqueue(hub.Delivery{Text: ptrFrame(closed)})
		}
	}
	c.server.updateGauges()
}

func (c *client) broadcast(ctx context.Context, f protocol.Frame) {
	c.mu.RLock()
	ch := c.channels[f.Topic]
	private, allowed, ack := false, false, false
	if ch != nil {
		private = ch.sub.Private
		allowed = ch.policies.BroadcastWrite
		ack = ch.sub.AckBroadcast
	}
	c.mu.RUnlock()
	if ch == nil {
		return
	}
	if private && !allowed {
		return
	}
	if !c.server.allowRate(ctx, c.tenant.ExternalID, "events", c.tenant.MaxEventsPerSecond, 1, eventRatePeriod, c.server.limits.event(c.tenant.ExternalID)) {
		c.system(f.Topic, "system", "error", "Too many messages per second")
		return
	}
	if len(f.Payload)+len(f.Binary) > c.tenant.MaxPayloadSizeInKB*1000+500 {
		if ack {
			c.errorReply(f, "payload_size_exceeded")
		}
		return
	}
	c.server.metric.ObservePayload(c.tenant.ExternalID, "broadcast", len(f.Payload)+len(f.Binary))
	if f.WireBinary && f.Kind == protocol.BinaryUserPush {
		if len(f.Metadata) > 0 && !json.Valid(f.Metadata) {
			c.server.metric.RecordError(c.tenant.ExternalID, "InvalidMessage")
			return
		}
		var descriptor struct {
			Event string `json:"event"`
		}
		_ = json.Unmarshal(f.Payload, &descriptor)
		encoding := byte(0)
		if f.Encoding != 0 {
			encoding = 1
		}
		// Native parses client metadata in the serializer but deliberately does
		// not copy it into the broadcast sent to subscribers.
		_, _ = c.server.hub.UserBroadcast(ch.sub, descriptor.Event, encoding, nil, f.Binary)
		c.server.publishCluster(cluster.Event{Kind: "user_broadcast", TenantID: c.tenant.ExternalID, Channel: ch.sub.Channel, Private: ch.sub.Private, SenderID: ch.sub.ID, Event: descriptor.Event, Encoding: encoding, Binary: f.Binary})
	} else if f.WireBinary && f.Kind == protocol.BinaryPush {
		// Phoenix binary push carries raw data but retains the event name.
		frame, _ := protocol.EncodeBinaryBroadcast(f.Topic, "broadcast", f.Binary)
		c.server.broadcastRaw(ch.sub, frame)
		c.server.publishCluster(cluster.Event{Kind: "raw", TenantID: c.tenant.ExternalID, Channel: ch.sub.Channel, Private: ch.sub.Private, SenderID: ch.sub.ID, Binary: frame})
	} else {
		var payload any
		if err := json.Unmarshal(f.Payload, &payload); err != nil {
			return
		}
		c.server.hub.Broadcast(ch.sub, payload)
		c.server.publishCluster(cluster.Event{Kind: "broadcast", TenantID: c.tenant.ExternalID, Channel: ch.sub.Channel, Private: ch.sub.Private, SenderID: ch.sub.ID, Payload: mustJSON(payload)})
	}
	if ack {
		c.enqueue(hub.Delivery{Text: ptrFrame(protocol.Reply(f.JoinRef, f.Ref, f.Topic, "ok", map[string]any{}))})
	}
}

func (c *client) presence(ctx context.Context, f protocol.Frame) {
	c.mu.RLock()
	ch := c.channels[f.Topic]
	private, presenceWrite := false, false
	if ch != nil {
		private = ch.sub.Private
		presenceWrite = ch.policies.PresenceWrite
	}
	c.mu.RUnlock()
	if ch == nil {
		return
	}
	if !c.server.allowRate(ctx, c.tenant.ExternalID, "presence", c.tenant.MaxPresenceEventsPerSecond, 1, time.Second, c.server.limits.presenceEvent(c.tenant.ExternalID)) {
		c.system(f.Topic, "system", "error", "Too many presence messages per second")
		return
	}
	if !ch.presenceLimit.Allow(c.presenceMax(), 1, time.Duration(c.presenceWindow())*time.Millisecond) {
		c.system(f.Topic, "system", "error", "Client presence rate limit exceeded")
		return
	}
	var msg struct {
		Event   string `json:"event"`
		Payload any    `json:"payload"`
	}
	if err := json.Unmarshal(f.Payload, &msg); err != nil {
		return
	}
	switch stringsLower(msg.Event) {
	case "track":
		if private && !presenceWrite {
			c.enqueue(hub.Delivery{Text: ptrFrame(protocol.Reply(f.JoinRef, f.Ref, f.Topic, "error", map[string]any{}))})
			return
		}
		payload, ok := msg.Payload.(map[string]any)
		if !ok {
			c.errorReply(f, "Presence track payload must be a map")
			return
		}
		raw, _ := json.Marshal(payload)
		if len(raw) > c.tenant.MaxPayloadSizeInKB*1000+500 {
			c.system(f.Topic, "system", "error", "Track message size exceeded")
			return
		}
		c.server.metric.ObservePayload(c.tenant.ExternalID, "presence", len(raw))
		c.server.metric.RecordPresence(c.tenant.ExternalID)
		c.server.hub.Track(ch.sub, payload)
		if key, ref, tracked, ok := c.server.hub.PresenceSnapshot(ch.sub); ok {
			c.server.publishCluster(cluster.Event{Kind: "presence_track", TenantID: c.tenant.ExternalID, Channel: ch.sub.Channel, Private: ch.sub.Private, SenderID: ch.sub.ID, Payload: mustJSON(map[string]any{"key": key, "ref": ref, "payload": tracked})})
		}
		c.enqueue(hub.Delivery{Text: ptrFrame(protocol.Reply(f.JoinRef, f.Ref, f.Topic, "ok", map[string]any{}))})
	case "untrack":
		c.server.metric.RecordPresence(c.tenant.ExternalID)
		c.publishPresenceUntrack(ch.sub)
		c.server.hub.Untrack(ch.sub)
		c.enqueue(hub.Delivery{Text: ptrFrame(protocol.Reply(f.JoinRef, f.Ref, f.Topic, "ok", map[string]any{}))})
	}
}

func (c *client) publishPresenceUntrack(sub *hub.Subscription) {
	if _, _, _, ok := c.server.hub.PresenceSnapshot(sub); !ok {
		return
	}
	c.server.publishCluster(cluster.Event{Kind: "presence_untrack", TenantID: c.tenant.ExternalID, Channel: sub.Channel, Private: sub.Private, SenderID: sub.ID})
}

func (c *client) refresh(ctx context.Context, f protocol.Frame) {
	var p struct {
		AccessToken *string `json:"access_token"`
	}
	if json.Unmarshal(f.Payload, &p) != nil || p.AccessToken == nil || isPublishable(*p.AccessToken) {
		return
	}
	c.mu.RLock()
	ch := c.channels[f.Topic]
	sameToken := ch != nil && ch.token == *p.AccessToken
	pol := tenantdb.Policies{}
	private, channelName, presenceEnabled := false, "", false
	if ch != nil {
		pol = ch.policies
		private = ch.sub.Private
		channelName = ch.sub.Channel
		presenceEnabled = ch.sub.PresenceEnabled
	}
	c.mu.RUnlock()
	if ch == nil || sameToken {
		return
	}
	claims, err := auth.VerifyTenant(*p.AccessToken, c.tenant.JWTSecret, c.tenant.JWTJWKS, c.server.cfg.JWTClaimValidators)
	if err != nil {
		c.shutdownChannel(f.Topic, jwtMessage(err))
		return
	}
	if private {
		pol, err = c.server.tenantDB.Authorize(ctx, c.tenant, channelName, claims, c.headers, presenceEnabled)
		if err != nil {
			c.shutdownChannel(f.Topic, "Realtime was unable to connect to the project database")
			return
		}
		if !pol.BroadcastRead {
			c.shutdownChannel(f.Topic, "You do not have permissions to read from this Channel topic: "+channelName)
			return
		}
	}
	c.mu.Lock()
	if c.channels[f.Topic] == ch {
		ch.token = *p.AccessToken
		ch.claims = claims
		ch.policies = pol
	}
	c.mu.Unlock()
	c.armTokenTimer(f.Topic, ch)
}

func (c *client) armTokenTimer(topic string, expected *channel) {
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.channels[topic]
	if current != expected || c.closed.Load() {
		return
	}
	if current.tokenTimer != nil {
		current.tokenTimer.Stop()
	}
	delay := channelTokenCheckDelay(current.claims, time.Now())
	if delay <= 0 {
		delay = time.Millisecond
	}
	token := current.token
	current.tokenTimer = time.AfterFunc(delay, func() { c.confirmChannelToken(topic, expected, token) })
}

func (c *client) confirmChannelToken(topic string, expected *channel, token string) {
	c.mu.RLock()
	current := c.channels[topic]
	if current != expected || current.token != token || c.closed.Load() {
		c.mu.RUnlock()
		return
	}
	c.mu.RUnlock()
	claims, err := auth.VerifyTenant(token, c.tenant.JWTSecret, c.tenant.JWTJWKS, c.server.cfg.JWTClaimValidators)
	if err != nil {
		c.shutdownChannelIfCurrent(topic, expected, jwtMessage(err))
		return
	}
	c.mu.Lock()
	if c.channels[topic] == expected && expected.token == token {
		expected.claims = claims
	}
	c.mu.Unlock()
	c.armTokenTimer(topic, expected)
}

func channelTokenCheckDelay(claims auth.Claims, now time.Time) time.Duration {
	var expiresAt int64
	found := true
	switch value := claims["exp"].(type) {
	case float64:
		expiresAt = int64(value)
	case float32:
		expiresAt = int64(value)
	case int:
		expiresAt = int64(value)
	case int64:
		expiresAt = value
	case json.Number:
		var err error
		expiresAt, err = value.Int64()
		found = err == nil
	default:
		found = false
	}
	if !found {
		return channelTokenCheckInterval
	}
	remaining := time.Unix(expiresAt, 0).Sub(now)
	if remaining > channelTokenCheckInterval {
		return channelTokenCheckInterval
	}
	return remaining
}

func (c *client) shutdownChannelIfCurrent(topic string, expected *channel, message string) {
	c.mu.RLock()
	current := c.channels[topic]
	c.mu.RUnlock()
	if current == expected {
		c.shutdownChannel(topic, message)
	}
}

func (c *client) shutdownChannel(topic, message string) {
	c.system(topic, "system", "error", message)
	c.mu.RLock()
	ch := c.channels[topic]
	c.mu.RUnlock()
	if ch == nil {
		return
	}
	closed := protocol.Message(topic, "phx_close", map[string]any{})
	closed.JoinRef = ch.sub.JoinRef
	closed.Ref = ch.sub.JoinRef
	c.enqueue(hub.Delivery{Text: ptrFrame(closed)})
	c.server.metric.RecordError(c.tenant.ExternalID, "ChannelShutdown")
	c.leave(protocol.Frame{Topic: topic}, false)
}

func (c *client) close() {
	if !c.closed.CompareAndSwap(false, true) {
		return
	}
	c.mu.RLock()
	topics := make([]string, 0, len(c.channels))
	for topic := range c.channels {
		topics = append(topics, topic)
	}
	c.mu.RUnlock()
	for _, topic := range topics {
		c.leave(protocol.Frame{Topic: topic}, false)
	}
	close(c.done)
	c.server.unregister(c)
	c.server.hub.LeaveClient(c.id)
}
func (c *client) errorReply(f protocol.Frame, reason string) {
	c.server.metric.RecordError(c.tenant.ExternalID, "ChannelError")
	c.enqueue(hub.Delivery{Text: ptrFrame(protocol.Reply(f.JoinRef, f.Ref, f.Topic, "error", map[string]any{"reason": reason}))})
}

func privateJoinAuthorizationError(err error) string {
	switch {
	case errors.Is(err, tenantdb.ErrAuthorizationPoolExhausted):
		return "IncreaseConnectionPool: Please increase your connection pool size"
	case errors.Is(err, tenantdb.ErrTenantDatabaseTooManyConnections):
		return "DatabaseLackOfConnections: Database can't accept more connections, Realtime won't connect"
	case errors.Is(err, tenantdb.ErrTenantDatabaseUnavailable):
		return "UnableToConnectToProject: Realtime was unable to connect to the project database"
	case errors.Is(err, tenantdb.ErrTenantConnectRateLimit):
		return "DatabaseConnectionRateLimitReached: Too many database connections attempts per second"
	case errors.Is(err, tenantdb.ErrAuthorizationQueryCanceled):
		return "QueryCanceled: authorization query canceled"
	case errors.Is(err, tenantdb.ErrAuthorizationMissingPartition):
		return "MissingPartition: Realtime was unable to find the expected messages partition"
	default:
		return "UnableToSetPolicies: Realtime was unable to connect to the project database"
	}
}
func (c *client) system(topic, extension, status, message string) {
	frame := protocol.Message(topic, "system", map[string]any{"extension": extension, "status": status, "message": message, "channel": trimRealtime(topic)})
	c.mu.RLock()
	if ch := c.channels[topic]; ch != nil {
		frame.JoinRef = ch.sub.JoinRef
	}
	c.mu.RUnlock()
	c.enqueue(hub.Delivery{Text: ptrFrame(frame)})
}
func (c *client) presenceMax() int {
	if c.tenant.MaxClientPresenceEventsPerWindow != nil && *c.tenant.MaxClientPresenceEventsPerWindow > 0 {
		return *c.tenant.MaxClientPresenceEventsPerWindow
	}
	return c.server.cfg.DefaultPresenceCalls
}
func (c *client) presenceWindow() int {
	if c.tenant.ClientPresenceWindowMS != nil && *c.tenant.ClientPresenceWindowMS > 0 {
		return *c.tenant.ClientPresenceWindowMS
	}
	return c.server.cfg.DefaultPresenceWindowMS
}

func ptrFrame(f protocol.Frame) *protocol.Frame { return &f }
func trimRealtime(v string) string {
	if len(v) >= 9 && v[:9] == "realtime:" {
		return v[9:]
	}
	return v
}
func isPublishable(v string) bool { return len(v) >= 3 && v[:3] == "sb_" }
func stringsLower(v string) string {
	b := []byte(v)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}
func jwtMessage(err error) string {
	switch {
	case errors.Is(err, auth.ErrMissingClaims):
		return "Fields `role` and `exp` are required in JWT"
	case errors.Is(err, auth.ErrMalformed):
		return "The token provided is not a valid JWT"
	case errors.Is(err, auth.ErrExpired):
		var expired *auth.ExpiredError
		if errors.As(err, &expired) {
			return fmt.Sprintf("Token has expired %d seconds ago", expired.SecondsAgo)
		}
		return "Token has expired 0 seconds ago"
	default:
		return "Unauthorized"
	}
}

func jwtJoinMessage(err error) string {
	if errors.Is(err, auth.ErrMalformed) {
		return "MalformedJWT: " + jwtMessage(err)
	}
	if errors.Is(err, auth.ErrSignature) {
		return "JwtSignatureError: Failed to validate JWT signature"
	}
	if errors.Is(err, auth.ErrSigner) {
		return "JwtSignerError: Failed to generate JWT signer, check your JWT secret or JWKS configuration"
	}
	return "InvalidJWTToken: " + jwtMessage(err)
}
