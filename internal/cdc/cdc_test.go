package cdc

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

func TestReshapeArrayPreservesDimensions(t *testing.T) {
	got := reshapeArray(
		[]any{int32(1), int32(2), int32(3), int32(4)},
		[]pgtype.ArrayDimension{{Length: 2, LowerBound: 1}, {Length: 2, LowerBound: 1}},
	)
	want := []any{[]any{int32(1), int32(2)}, []any{int32(3), int32(4)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reshapeArray() = %#v, want %#v", got, want)
	}
}

func TestChangeBufferBoundsCommittedTransactionMemory(t *testing.T) {
	buffer := newChangeBuffer(2, 1<<20)
	first := Change{Schema: "public", Table: "items", EventType: "INSERT", New: map[string]any{"id": 1}}
	second := Change{Schema: "public", Table: "items", EventType: "INSERT", New: map[string]any{"id": 2}}
	if flushed := buffer.Add(first); flushed != nil {
		t.Fatalf("first change flushed early: %#v", flushed)
	}
	flushed := buffer.Add(second)
	if len(flushed) != 2 || flushed[0].New["id"] != 1 || flushed[1].New["id"] != 2 {
		t.Fatalf("count-bounded flush mismatch: %#v", flushed)
	}
	if drained := buffer.Drain(); drained != nil {
		t.Fatalf("buffer was not empty after flush: %#v", drained)
	}

	bytesBound := newChangeBuffer(100, 1)
	if flushed = bytesBound.Add(first); len(flushed) != 1 {
		t.Fatalf("byte-bounded flush mismatch: %#v", flushed)
	}
	bytesBound.Add(first)
	bytesBound.Reset()
	if drained := bytesBound.Drain(); drained != nil {
		t.Fatalf("reset retained transaction changes: %#v", drained)
	}
}

func TestPollMaxChanges(t *testing.T) {
	configured := tenant.Tenant{Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{"poll_max_changes": "17"}}}}
	if got := pollMaxChanges(configured); got != 17 {
		t.Fatalf("poll max changes=%d want=17", got)
	}
	invalid := tenant.Tenant{Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{"poll_max_changes": 0}}}}
	if got := pollMaxChanges(invalid); got != defaultPollMaxChanges {
		t.Fatalf("invalid poll max changes=%d want=%d", got, defaultPollMaxChanges)
	}
}

func TestReplicationSlotNeedsRecreate(t *testing.T) {
	cases := []struct {
		name  string
		state replicationSlotState
		want  bool
	}{
		{name: "healthy", state: replicationSlotState{walStatus: "reserved"}, want: false},
		{name: "lost wal", state: replicationSlotState{walStatus: "lost"}, want: true},
		{name: "invalidation reason", state: replicationSlotState{invalidationReason: "wal_removed"}, want: true},
		{name: "active lost slot", state: replicationSlotState{active: true, walStatus: "lost"}, want: true},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if got := replicationSlotNeedsRecreate(tt.state); got != tt.want {
				t.Fatalf("replicationSlotNeedsRecreate(%+v)=%v want %v", tt.state, got, tt.want)
			}
		})
	}
}

func TestReshapeArrayNormalizesNestedUUID(t *testing.T) {
	uuidBytes := [16]byte{0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40, 0x00}
	got := reshapeArray([]any{uuidBytes}, []pgtype.ArrayDimension{{Length: 1, LowerBound: 1}})
	want := []any{"123e4567-e89b-12d3-a456-426614174000"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reshapeArray() = %#v, want %#v", got, want)
	}
}

func TestRestrictToReplicaIdentityDropsNullPlaceholders(t *testing.T) {
	row := map[string]any{"id": int64(7), "value": nil}
	relation := &pglogrepl.RelationMessage{Columns: []*pglogrepl.RelationMessageColumn{
		{Flags: 1, Name: "id"},
		{Flags: 0, Name: "value"},
	}}
	restrictToReplicaIdentity(row, relation)
	want := map[string]any{"id": int64(7)}
	if !reflect.DeepEqual(row, want) {
		t.Fatalf("restrictToReplicaIdentity() = %#v, want %#v", row, want)
	}
}

func TestDecodeTuplePreservesDatabaseBroadcastJSONText(t *testing.T) {
	types := pgtype.NewMap()
	jsonb, ok := types.TypeForName("jsonb")
	if !ok {
		t.Fatal("jsonb type is unavailable")
	}
	relation := &pglogrepl.RelationMessage{Namespace: "realtime", RelationName: "messages", Columns: []*pglogrepl.RelationMessageColumn{{Name: "payload", DataType: jsonb.OID}}}
	tuple := &pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{DataType: 't', Data: []byte(`{"ok": true}`)}}}
	row, errs := decodeTuple(relation, tuple, types)
	if len(errs) != 0 || row["payload"] != `{"ok": true}` {
		t.Fatalf("database Broadcast payload=%#v errors=%v", row["payload"], errs)
	}
}

func TestPassiveCallbacksReceiveRelayedAndPromotedChanges(t *testing.T) {
	m := NewManager()
	tenantValue := tenant.Tenant{ExternalID: "placed-tenant"}
	got := make(chan Change, 2)
	m.AddPassive(tenantValue, "subscription", func(change Change) error { got <- change; return nil })
	if tenants := m.PassiveTenants(); len(tenants) != 1 || tenants[0].ExternalID != tenantValue.ExternalID {
		t.Fatalf("passive tenant snapshot = %#v", tenants)
	}
	if err := m.EmitTenant(tenantValue.ExternalID, Change{EventType: "INSERT"}); err != nil {
		t.Fatal(err)
	}
	if change := <-got; change.EventType != "INSERT" {
		t.Fatalf("relayed passive change = %#v", change)
	}
	if err := m.emitPassive(tenantValue.ExternalID, Change{EventType: "UPDATE"}); err != nil {
		t.Fatal(err)
	}
	if change := <-got; change.EventType != "UPDATE" {
		t.Fatalf("promoted passive change = %#v", change)
	}
	m.RemovePassive(tenantValue.ExternalID, "subscription")
	if tenants := m.PassiveTenants(); len(tenants) != 0 {
		t.Fatalf("passive callback was retained: %#v", tenants)
	}
}

func TestPassiveBatchCallbackAndObserverRunOncePerBatch(t *testing.T) {
	m := NewManager()
	tenantValue := tenant.Tenant{ExternalID: "batch-tenant"}
	observed := make(chan int, 1)
	delivered := make(chan []Change, 1)
	m.SetObserver(func(tenantID string, changes []Change) {
		if tenantID != tenantValue.ExternalID {
			t.Errorf("observer tenant = %q", tenantID)
		}
		observed <- len(changes)
	})
	m.AddPassiveBatch(tenantValue, "subscription", func(changes []Change) error {
		delivered <- append([]Change(nil), changes...)
		return nil
	})
	if err := m.EmitTenantBatch(tenantValue.ExternalID, []Change{{EventType: "INSERT"}, {EventType: "UPDATE"}}); err != nil {
		t.Fatal(err)
	}
	if count := <-observed; count != 2 {
		t.Fatalf("observer batch = %d", count)
	}
	changes := <-delivered
	if len(changes) != 2 || changes[0].EventType != "INSERT" || changes[1].EventType != "UPDATE" {
		t.Fatalf("delivered batch = %#v", changes)
	}
}

func TestCallbackFailureIsReturnedForDurableReplay(t *testing.T) {
	m := NewManager()
	want := errors.New("authorization database unavailable")
	m.AddPassiveBatch(tenant.Tenant{ExternalID: "tenant"}, "subscription", func([]Change) error { return want })
	if err := m.EmitTenantBatch("tenant", []Change{{EventType: "INSERT"}}); !errors.Is(err, want) {
		t.Fatalf("EmitTenantBatch error = %v, want %v", err, want)
	}
}

func TestRelayFailureStopsLocalDelivery(t *testing.T) {
	m := NewManager()
	want := errors.New("relay unavailable")
	m.SetRelay(func(string, []Change) error { return want })
	delivered := false
	w := &worker{
		tenant:  tenant.Tenant{ExternalID: "tenant"},
		manager: m,
		callbacks: map[string]callbackEntry{"subscription": {single: func(Change) error {
			delivered = true
			return nil
		}}},
	}
	if err := w.emitBatch([]Change{{EventType: "INSERT"}}); !errors.Is(err, want) {
		t.Fatalf("emitBatch error = %v, want %v", err, want)
	}
	if delivered {
		t.Fatal("local callback ran before durable relay succeeded")
	}
}

func TestFullXidWidensAcrossEpochs(t *testing.T) {
	cases := []struct {
		ref  uint64
		xid  uint32
		want uint64
	}{
		{ref: 1000, xid: 990, want: 990},
		{ref: 1000, xid: 1010, want: 1010},
		{ref: 1<<32 + 5, xid: 0xFFFFFFF0, want: 0xFFFFFFF0},
		{ref: 0xFFFFFFF0, xid: 5, want: 1<<32 + 5},
		{ref: 3<<32 | 100, xid: 50, want: 3<<32 | 50},
		{ref: 0, xid: 50, want: 0},
	}
	for _, tc := range cases {
		if got := fullXid(tc.ref, tc.xid); got != tc.want {
			t.Fatalf("fullXid(%d, %d) = %d, want %d", tc.ref, tc.xid, got, tc.want)
		}
	}
}

type recordingGroup struct {
	mu      sync.Mutex
	members [][]any
	batches [][]Change
	resets  []string // "<reason> -> <member count>", interleaved order kept in events
	events  []string
	err     error
}

func (g *recordingGroup) StreamReset(_ string, reason string, members []any) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.resets = append(g.resets, fmt.Sprintf("%s -> %d", reason, len(members)))
	g.events = append(g.events, "reset")
}

func (g *recordingGroup) DispatchGroup(_ string, changes []Change, members []any) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.members = append(g.members, append([]any(nil), members...))
	g.batches = append(g.batches, append([]Change(nil), changes...))
	g.events = append(g.events, fmt.Sprintf("changes:%d", len(changes)))
	return g.err
}

func TestGroupMembersAreDispatchedOncePerBatch(t *testing.T) {
	m := NewManager()
	group := &recordingGroup{}
	tenantValue := tenant.Tenant{ExternalID: "group-tenant"}
	m.AddPassiveGroupMember(tenantValue, "a", group, "member-a")
	m.AddPassiveGroupMember(tenantValue, "b", group, "member-b")
	plain := 0
	m.AddPassive(tenantValue, "plain", func(Change) error { plain++; return nil })
	if err := m.EmitTenantBatch(tenantValue.ExternalID, []Change{{EventType: "INSERT"}, {EventType: "UPDATE"}}); err != nil {
		t.Fatal(err)
	}
	if len(group.members) != 1 || len(group.members[0]) != 2 {
		t.Fatalf("group calls = %#v, want one call with both members", group.members)
	}
	if len(group.batches[0]) != 2 {
		t.Fatalf("group batch = %#v", group.batches[0])
	}
	if plain != 2 {
		t.Fatalf("plain callback saw %d changes, want 2", plain)
	}
}

func TestGroupFailureIsReturnedForDurableReplay(t *testing.T) {
	m := NewManager()
	want := errors.New("authorization database unavailable")
	m.AddPassiveGroupMember(tenant.Tenant{ExternalID: "tenant"}, "subscription", &recordingGroup{err: want}, nil)
	if err := m.EmitTenantBatch("tenant", []Change{{EventType: "INSERT"}}); !errors.Is(err, want) {
		t.Fatalf("EmitTenantBatch error = %v, want %v", err, want)
	}
}

func waitUntil(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestDispatcherCoalescesQueuedTransactionsAndAcknowledgesAfterDelivery(t *testing.T) {
	release := make(chan struct{})
	var mu sync.Mutex
	var batches [][]Change
	w := &worker{tenant: tenant.Tenant{ExternalID: "tenant"}, manager: NewManager(), callbacks: map[string]callbackEntry{
		"subscription": {batch: func(changes []Change) error {
			mu.Lock()
			batches = append(batches, append([]Change(nil), changes...))
			first := len(batches) == 1
			mu.Unlock()
			if first {
				<-release
			}
			return nil
		}},
	}}
	d := newDispatcher(w, 100)
	ctx, stop := context.WithCancelCause(context.Background())
	go d.run(ctx, stop)
	defer func() { stop(nil); <-d.done }()
	enqueue := func(id int, end pglogrepl.LSN) {
		t.Helper()
		tx := pendingTx{changes: []Change{{EventType: "INSERT", New: map[string]any{"id": id}}}, bytes: 10, endLSN: end, commit: time.Now()}
		if err := d.enqueue(ctx, tx, nil); err != nil {
			t.Fatal(err)
		}
	}
	enqueue(1, 200)
	waitUntil(t, "first delivery", func() bool { mu.Lock(); defer mu.Unlock(); return len(batches) == 1 })
	if d.acked() != 100 {
		t.Fatalf("acknowledged %v before the commit was delivered", d.acked())
	}
	enqueue(2, 300)
	enqueue(3, 0) // a chunk of a transaction still being decoded
	enqueue(4, 400)
	close(release)
	waitUntil(t, "acknowledgement of the last commit", func() bool { return d.acked() == 400 })
	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 2 || len(batches[1]) != 3 {
		t.Fatalf("batches = %#v, want the three queued transactions coalesced into the second", batches)
	}
	for k, want := range []int{2, 3, 4} {
		if got := batches[1][k].New["id"]; got != want {
			t.Fatalf("coalesced change %d id = %v, want %d", k, got, want)
		}
	}
	if d.queued() != 0 || d.bytes.Load() != 0 {
		t.Fatalf("queue accounting after drain: changes %d bytes %d", d.queued(), d.bytes.Load())
	}
}

func TestDispatcherFailureStopsSessionWithoutAcknowledging(t *testing.T) {
	want := errors.New("authorization database unavailable")
	w := &worker{tenant: tenant.Tenant{ExternalID: "tenant"}, manager: NewManager(), callbacks: map[string]callbackEntry{
		"subscription": {batch: func([]Change) error { return want }},
	}}
	d := newDispatcher(w, 100)
	ctx, stop := context.WithCancelCause(context.Background())
	go d.run(ctx, stop)
	if err := d.enqueue(ctx, pendingTx{changes: []Change{{EventType: "INSERT"}}, endLSN: 200}, nil); err != nil {
		t.Fatal(err)
	}
	<-d.done
	if err := sessionError(ctx, context.Canceled); !errors.Is(err, want) {
		t.Fatalf("session error = %v, want the delivery failure", err)
	}
	if d.acked() != 100 {
		t.Fatalf("failed delivery acknowledged %v", d.acked())
	}
}

func TestDispatcherEnqueueKeepsConnectionAliveWhileFull(t *testing.T) {
	previous := blockedKeepalive
	blockedKeepalive = 5 * time.Millisecond
	defer func() { blockedKeepalive = previous }()
	release := make(chan struct{})
	w := &worker{tenant: tenant.Tenant{ExternalID: "tenant"}, manager: NewManager(), callbacks: map[string]callbackEntry{
		"subscription": {batch: func([]Change) error { <-release; return nil }},
	}}
	d := newDispatcher(w, 0)
	ctx, stop := context.WithCancelCause(context.Background())
	go d.run(ctx, stop)
	defer func() { stop(nil); <-d.done }()
	// The first transaction occupies the dispatcher, the second fills the byte budget.
	if err := d.enqueue(ctx, pendingTx{changes: []Change{{EventType: "INSERT"}}, bytes: 1, endLSN: 1}, nil); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "dispatcher busy", func() bool { return d.queued() == 0 })
	if err := d.enqueue(ctx, pendingTx{changes: []Change{{EventType: "INSERT"}}, bytes: maxQueuedBytes, endLSN: 2}, nil); err != nil {
		t.Fatal(err)
	}
	var keepalives atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- d.enqueue(ctx, pendingTx{changes: []Change{{EventType: "INSERT"}}, bytes: 1, endLSN: 3}, func() error { keepalives.Add(1); return nil })
	}()
	waitUntil(t, "keepalives while blocked", func() bool { return keepalives.Load() >= 2 })
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "all commits delivered", func() bool { return d.acked() == 3 })
}

func TestChangeBufferReportsDrainedBytes(t *testing.T) {
	buffer := newChangeBuffer(10, 1<<20)
	buffer.Add(Change{Schema: "public", Table: "items", EventType: "INSERT", New: map[string]any{"id": 1}})
	chunk := buffer.Drain()
	if len(chunk) != 1 || buffer.lastBytes <= 0 {
		t.Fatalf("drained %d changes, %d bytes", len(chunk), buffer.lastBytes)
	}
	if buffer.Drain() != nil || buffer.lastBytes != 0 {
		t.Fatalf("empty drain reported %d bytes", buffer.lastBytes)
	}
}

func TestAckTarget(t *testing.T) {
	cases := []struct {
		name                          string
		delivered, idleLSN, idleAfter pglogrepl.LSN
		want                          pglogrepl.LSN
	}{
		{"nothing received yet, server idle", 100, 500, 0, 500},
		{"idle report older than the delivered commit", 300, 200, 0, 300},
		{"commit received before the report still being delivered", 100, 500, 300, 100},
		{"commit received before the report delivered", 300, 500, 300, 500},
		{"later commit delivered too", 700, 500, 300, 700},
		{"no idle report", 300, 0, 0, 300},
	}
	for _, tc := range cases {
		if got := ackTarget(tc.delivered, tc.idleLSN, tc.idleAfter); got != tc.want {
			t.Fatalf("%s: ackTarget(%d, %d, %d) = %d, want %d", tc.name, tc.delivered, tc.idleLSN, tc.idleAfter, got, tc.want)
		}
	}
}

func TestDispatcherDeliversResetNoticeInOrder(t *testing.T) {
	m := NewManager()
	group := &recordingGroup{}
	var relayMu sync.Mutex
	var relayed []string
	m.SetResetRelay(func(tenantID, reason string) error {
		relayMu.Lock()
		relayed = append(relayed, tenantID+": "+reason)
		relayMu.Unlock()
		return errors.New("relay unavailable") // local subscribers must still be told
	})
	tenantValue := tenant.Tenant{ExternalID: "tenant"}
	m.AddPassiveGroupMember(tenantValue, "passive", group, "passive-member")
	w := &worker{tenant: tenantValue, manager: m, callbacks: map[string]callbackEntry{
		"local": {group: group, member: "local-member"},
		"plain": {single: func(Change) error { return nil }},
	}}
	d := newDispatcher(w, 100)
	ctx, stop := context.WithCancelCause(context.Background())
	// Queue everything before the dispatcher starts, so that it sees the
	// notice with transactions already waiting behind it, and a second notice
	// behind those.
	for _, tx := range []pendingTx{
		{reset: "slot invalidated"},
		{changes: []Change{{EventType: "INSERT"}}, endLSN: 200, commit: time.Now()},
		{changes: []Change{{EventType: "UPDATE"}}, endLSN: 300, commit: time.Now()},
		{reset: "again"},
		{changes: []Change{{EventType: "DELETE"}}, endLSN: 400, commit: time.Now()},
	} {
		if err := d.enqueue(ctx, tx, nil); err != nil {
			t.Fatal(err)
		}
	}
	go d.run(ctx, stop)
	defer func() { stop(nil); <-d.done }()
	waitUntil(t, "last commit acknowledged", func() bool { return d.acked() == 400 })
	group.mu.Lock()
	defer group.mu.Unlock()
	if want := []string{"reset", "changes:2", "reset", "changes:1"}; !reflect.DeepEqual(group.events, want) {
		t.Fatalf("delivery order = %v, want %v", group.events, want)
	}
	if want := []string{"slot invalidated -> 2", "again -> 2"}; !reflect.DeepEqual(group.resets, want) {
		t.Fatalf("reset notices = %v, want %v (local and passive members, not the plain callback)", group.resets, want)
	}
	relayMu.Lock()
	defer relayMu.Unlock()
	if want := []string{"tenant: slot invalidated", "tenant: again"}; !reflect.DeepEqual(relayed, want) {
		t.Fatalf("relayed = %v, want %v", relayed, want)
	}
}

func TestNotifyResetReachesLocalAndPassiveGroupMembers(t *testing.T) {
	m := NewManager()
	group := &recordingGroup{}
	tenantValue := tenant.Tenant{ExternalID: "tenant"}
	m.AddPassiveGroupMember(tenantValue, "passive", group, "passive-member")
	m.workers[tenantValue.ExternalID] = &worker{tenant: tenantValue, manager: m, callbacks: map[string]callbackEntry{
		"local": {group: group, member: "local-member"},
	}}
	m.NotifyReset(tenantValue.ExternalID, "relayed")
	m.NotifyReset("another-tenant", "ignored")
	if want := []string{"relayed -> 2"}; !reflect.DeepEqual(group.resets, want) {
		t.Fatalf("reset notices = %v, want %v", group.resets, want)
	}
}

func TestDispatcherReportsHowFarBehindDeliveryIs(t *testing.T) {
	release := make(chan struct{})
	m := NewManager()
	var mu sync.Mutex
	var latencies []time.Duration
	m.SetDispatched(func(_ string, changes int, latency time.Duration) {
		mu.Lock()
		latencies = append(latencies, latency)
		mu.Unlock()
	})
	w := &worker{tenant: tenant.Tenant{ExternalID: "tenant"}, manager: m, callbacks: map[string]callbackEntry{
		"subscription": {batch: func([]Change) error { <-release; return nil }},
	}}
	d := newDispatcher(w, 0)
	ctx, stop := context.WithCancelCause(context.Background())
	go d.run(ctx, stop)
	defer func() { stop(nil); <-d.done }()
	if d.behind() != 0 {
		t.Fatalf("idle dispatcher is behind by %v", d.behind())
	}
	committed := time.Now().Add(-3 * time.Second)
	if err := d.enqueue(ctx, pendingTx{changes: []Change{{EventType: "INSERT"}}, endLSN: 10, commit: committed}, nil); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "delivery in flight", func() bool { return d.behind() >= 3*time.Second })
	close(release)
	waitUntil(t, "delivery acknowledged", func() bool { return d.acked() == 10 })
	if d.behind() != 0 {
		t.Fatalf("dispatcher with nothing pending is behind by %v", d.behind())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(latencies) != 1 || latencies[0] < 3*time.Second {
		t.Fatalf("delivery latencies = %v, want one of at least 3s", latencies)
	}
}
