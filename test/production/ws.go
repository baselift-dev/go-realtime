package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

type wireFrame struct {
	JoinRef string
	Ref     string
	Topic   string
	Event   string
	Payload map[string]any
	Binary  []byte
}

type observer struct {
	mu         sync.Mutex
	events     map[string]int64
	latencies  []int64
	cdcIDs     map[string]int
	readErrors int64
}

type observerSnapshot struct {
	Events           map[string]int64 `json:"events"`
	Samples          int              `json:"latency_samples"`
	P50MS            float64          `json:"p50_ms"`
	P95MS            float64          `json:"p95_ms"`
	P99MS            float64          `json:"p99_ms"`
	CDCUnique        int              `json:"cdc_unique"`
	CDCDuplicates    int              `json:"cdc_duplicates"`
	ClientReadErrors int64            `json:"client_read_errors"`
}

type observerMark struct {
	events    map[string]int64
	latencies int
}

func newObserver() *observer {
	return &observer{events: map[string]int64{}, cdcIDs: map[string]int{}}
}

func (o *observer) record(f wireFrame) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events[f.Event]++
	if f.Event == "broadcast" {
		if body, ok := f.Payload["payload"].(map[string]any); ok {
			o.addSentLatency(body["sent_ns"])
		}
	}
	if f.Event == "binary_broadcast" && len(f.Binary) >= 8 {
		sent := int64(binary.BigEndian.Uint64(f.Binary[:8]))
		if sent > 0 {
			o.latencies = append(o.latencies, time.Now().UnixNano()-sent)
		}
	}
	if f.Event == "postgres_changes" {
		data, _ := f.Payload["data"].(map[string]any)
		record, _ := data["record"].(map[string]any)
		id := fmt.Sprint(record["id"])
		if id != "" && id != "<nil>" {
			o.cdcIDs[id]++
		}
		o.addSentLatency(record["sent_ns"])
	}
}

func (o *observer) addSentLatency(raw any) {
	if raw == nil {
		return
	}
	sent, err := strconv.ParseInt(fmt.Sprint(raw), 10, 64)
	if err == nil && sent > 0 {
		o.latencies = append(o.latencies, time.Now().UnixNano()-sent)
	}
}

func (o *observer) addReadError() { atomic.AddInt64(&o.readErrors, 1) }

func (o *observer) snapshot() observerSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.snapshotLocked(nil)
}

func (o *observer) mark() observerMark {
	o.mu.Lock()
	defer o.mu.Unlock()
	events := make(map[string]int64, len(o.events))
	for key, value := range o.events {
		events[key] = value
	}
	return observerMark{events: events, latencies: len(o.latencies)}
}

func (o *observer) since(mark observerMark) observerSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.snapshotLocked(&mark)
}

func (o *observer) snapshotLocked(mark *observerMark) observerSnapshot {
	start := 0
	if mark != nil && mark.latencies <= len(o.latencies) {
		start = mark.latencies
	}
	values := append([]int64(nil), o.latencies[start:]...)
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	events := make(map[string]int64, len(o.events))
	for key, value := range o.events {
		if mark != nil {
			value -= mark.events[key]
		}
		events[key] = value
	}
	duplicates := 0
	for _, count := range o.cdcIDs {
		if count > 1 {
			duplicates += count - 1
		}
	}
	return observerSnapshot{
		Events: events, Samples: len(values), P50MS: durationPercentile(values, .50),
		P95MS: durationPercentile(values, .95), P99MS: durationPercentile(values, .99),
		CDCUnique: len(o.cdcIDs), CDCDuplicates: duplicates, ClientReadErrors: atomic.LoadInt64(&o.readErrors),
	}
}

func (o *observer) cdcCounts() map[string]int {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make(map[string]int, len(o.cdcIDs))
	for id, count := range o.cdcIDs {
		out[id] = count
	}
	return out
}

func (o *observer) hasCDCID(id string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.cdcIDs[id] > 0
}

type wsClient struct {
	conn      *websocket.Conn
	observer  *observer
	events    chan wireFrame
	done      chan struct{}
	stop      chan struct{}
	writeMu   sync.Mutex
	closeOnce sync.Once
	closing   atomic.Bool
}

type joinSpec struct {
	Tenant          string
	Node            int
	Topic           string
	Token           string
	Private         bool
	Presence        bool
	PresenceKey     string
	PostgresChanges []map[string]any
	Read            bool
}

func (r *runner) joinClient(ctx context.Context, spec joinSpec, obs *observer) (*wsClient, time.Duration, error) {
	endpoint := tenantEndpoint(r.cfg.WSURLs[spec.Node%len(r.cfg.WSURLs)], spec.Tenant)
	started := time.Now()
	conn, _, err := websocket.Dial(ctx, endpoint+"?vsn=2.0.0&apikey="+spec.Token, nil)
	if err != nil {
		return nil, 0, err
	}
	// Production Realtime allows multi-megabyte payloads. The websocket
	// package's conservative default would otherwise make the load client,
	// rather than the server, reject the 64 KiB slow-consumer frames.
	conn.SetReadLimit(16 << 20)
	topic := spec.Topic
	if topic == "" {
		topic = "realtime:load"
	}
	join := map[string]any{
		"private":          spec.Private,
		"broadcast":        map[string]any{"ack": false, "self": false},
		"presence":         map[string]any{"enabled": spec.Presence, "key": spec.PresenceKey},
		"postgres_changes": spec.PostgresChanges,
	}
	ref := strconv.FormatInt(time.Now().UnixNano(), 36)
	if err = writeWS(ctx, conn, []any{ref, ref, topic, "phx_join", map[string]any{"config": join, "access_token": spec.Token}}); err != nil {
		conn.CloseNow()
		return nil, 0, err
	}
	client := &wsClient{conn: conn, observer: obs, events: make(chan wireFrame, 256), done: make(chan struct{}), stop: make(chan struct{})}
	for {
		typ, raw, readErr := conn.Read(ctx)
		if readErr != nil {
			conn.CloseNow()
			return nil, 0, readErr
		}
		frame, ok := decodeWireFrame(typ, raw)
		if !ok {
			continue
		}
		if obs != nil {
			obs.record(frame)
		}
		if frame.Event != "phx_reply" || frame.Ref != ref {
			select {
			case client.events <- frame:
			default:
			}
			continue
		}
		if frame.Payload["status"] != "ok" {
			conn.CloseNow()
			return nil, 0, fmt.Errorf("join rejected: %#v", frame.Payload)
		}
		break
	}
	joinDuration := time.Since(started)
	if spec.Read {
		go client.readLoop()
	}
	go client.heartbeatLoop()
	return client, joinDuration, nil
}

// heartbeatLoop mirrors the Phoenix heartbeat emitted by Realtime clients.
// Without it the server correctly closes an otherwise active socket after the
// configured heartbeat timeout, which would turn any test longer than two
// minutes into a client-harness failure rather than a service measurement.
func (c *wsClient) heartbeatLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-c.done:
			return
		case <-ticker.C:
			ref := strconv.FormatInt(time.Now().UnixNano(), 36)
			if err := c.write([]any{nil, ref, "phoenix", "heartbeat", map[string]any{}}); err != nil {
				return
			}
		}
	}
}

func (c *wsClient) readLoop() {
	defer close(c.done)
	for {
		typ, raw, err := c.conn.Read(context.Background())
		if err != nil {
			if websocket.CloseStatus(err) == -1 && c.observer != nil && !c.closing.Load() {
				c.observer.addReadError()
			}
			return
		}
		frame, ok := decodeWireFrame(typ, raw)
		if !ok {
			continue
		}
		if c.observer != nil {
			c.observer.record(frame)
		}
		select {
		case c.events <- frame:
		default:
		}
	}
}

func (c *wsClient) write(value any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return writeWS(ctx, c.conn, value)
}

func (c *wsClient) writeBinary(raw []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return c.conn.Write(ctx, websocket.MessageBinary, raw)
}

func (c *wsClient) await(event string, timeout time.Duration) (wireFrame, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case frame := <-c.events:
			if frame.Event == event {
				return frame, nil
			}
		case <-c.done:
			return wireFrame{}, fmt.Errorf("connection closed before %s", event)
		case <-timer.C:
			return wireFrame{}, fmt.Errorf("timeout waiting for %s", event)
		}
	}
}

func (c *wsClient) close() {
	c.closeOnce.Do(func() {
		c.closing.Store(true)
		close(c.stop)
		_ = c.conn.CloseNow()
	})
}

func writeWS(ctx context.Context, conn *websocket.Conn, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, raw)
}

func decodeWireFrame(typ websocket.MessageType, raw []byte) (wireFrame, bool) {
	if typ == websocket.MessageBinary {
		if len(raw) < 5 || raw[0] != 4 {
			return wireFrame{}, false
		}
		topicLen, eventLen, metadataLen := int(raw[1]), int(raw[2]), int(raw[3])
		offset := 5
		if offset+topicLen+eventLen+metadataLen > len(raw) {
			return wireFrame{}, false
		}
		topic := string(raw[offset : offset+topicLen])
		offset += topicLen
		event := string(raw[offset : offset+eventLen])
		offset += eventLen + metadataLen
		return wireFrame{Topic: topic, Event: "binary_broadcast", Payload: map[string]any{"user_event": event}, Binary: append([]byte(nil), raw[offset:]...)}, true
	}
	var fields []json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields) < 5 {
		return wireFrame{}, false
	}
	var frame wireFrame
	_ = json.Unmarshal(fields[0], &frame.JoinRef)
	_ = json.Unmarshal(fields[1], &frame.Ref)
	_ = json.Unmarshal(fields[2], &frame.Topic)
	_ = json.Unmarshal(fields[3], &frame.Event)
	if len(fields[4]) > 0 {
		decoder := json.NewDecoder(bytes.NewReader(fields[4]))
		decoder.UseNumber()
		_ = decoder.Decode(&frame.Payload)
	}
	if frame.Payload == nil {
		frame.Payload = map[string]any{}
	}
	return frame, true
}

func encodeUserBroadcast(joinRef, ref, topic, event string, payload []byte) ([]byte, error) {
	parts := []string{joinRef, ref, topic, event, ""}
	for _, value := range parts {
		if len(value) > 255 {
			return nil, fmt.Errorf("binary field too large")
		}
	}
	raw := []byte{3, byte(len(joinRef)), byte(len(ref)), byte(len(topic)), byte(len(event)), 0, 0}
	for _, value := range parts {
		raw = append(raw, value...)
	}
	return append(raw, payload...), nil
}

func durationPercentile(values []int64, percentile float64) float64 {
	if len(values) == 0 {
		return 0
	}
	index := int(float64(len(values)-1) * percentile)
	return float64(values[index]) / float64(time.Millisecond)
}

func closeClients(clients []*wsClient) {
	for _, client := range clients {
		if client != nil {
			client.close()
		}
	}
}
