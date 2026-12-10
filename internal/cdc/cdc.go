package cdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/supabase-community/go-realtime/internal/tenant"
	"github.com/supabase-community/go-realtime/internal/tenantdb"
)

type Change struct {
	Schema          string         `json:"schema"`
	Table           string         `json:"table"`
	CommitTimestamp string         `json:"commit_timestamp"`
	EventType       string         `json:"type"`
	Columns         []Column       `json:"columns"`
	New             map[string]any `json:"record,omitempty"`
	Old             map[string]any `json:"old_record,omitempty"`
	Errors          []string       `json:"errors"`
	// Xid is the 64-bit id of the transaction that committed the change (0 when
	// unknown). RLS authorization uses it to tell a row hidden by policy from one
	// whose commit is not yet visible to new snapshots. It travels with relayed
	// changes but is stripped before a change is sent to a client.
	Xid uint64 `json:"xid,omitempty"`
}

type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
	Key  bool   `json:"-"`
}

type Callback func(Change) error
type BatchCallback func([]Change) error

// Group receives a change batch once for all of its local subscriptions of a
// tenant, so a consumer can authorize every subscriber together (one database
// round trip per batch) instead of once per subscription.
type Group interface {
	DispatchGroup(tenantID string, changes []Change, members []any) error
	// StreamReset tells the members that the tenant's stream could not resume
	// from its last acknowledged position (reason says why), so changes
	// committed in between may never be delivered.
	StreamReset(tenantID, reason string, members []any)
}

// StreamStats is the health of a tenant's replication stream as its owner
// last observed it.
type StreamStats struct {
	// Streaming is false while the owner is reconnecting.
	Streaming bool
	// LagBytes is the WAL the server has written past the last acknowledged
	// position.
	LagBytes int64
	// Behind is the age of the oldest change not yet delivered, by its commit
	// timestamp; zero when everything received was delivered.
	Behind time.Duration
}

type callbackEntry struct {
	single Callback
	batch  BatchCallback
	group  Group
	member any
}

type Manager struct {
	mu         sync.Mutex
	workers    map[string]*worker
	passive    map[string]*passiveTenant
	relayMu    sync.RWMutex
	relay      func(string, []Change) error
	admitMu    sync.RWMutex
	admit      func(tenant.Tenant, Change) bool
	statusMu   sync.RWMutex
	status     func(string, bool)
	observeMu  sync.RWMutex
	observe    func(string, []Change)
	hooksMu    sync.RWMutex
	stats      func(tenantID string, stats *StreamStats)
	dispatched func(tenantID string, changes int, latency time.Duration)
	resetRelay func(tenantID, reason string) error
}

type passiveTenant struct {
	tenant    tenant.Tenant
	callbacks map[string]callbackEntry
}

type worker struct {
	mu        sync.RWMutex
	tenant    tenant.Tenant
	callbacks map[string]callbackEntry
	cancel    context.CancelFunc
	ready     chan struct{}
	readyOnce sync.Once
	readyErr  error
	manager   *Manager
	done      chan struct{}
	resetSlot bool
	connected bool
	// streamStart is when the current replicate call began streaming; zero
	// until then. Only the run goroutine touches it.
	streamStart time.Time
}

func NewManager() *Manager {
	return &Manager{workers: map[string]*worker{}, passive: map[string]*passiveTenant{}}
}

func (m *Manager) SetRelay(relay func(string, []Change) error) {
	m.relayMu.Lock()
	m.relay = relay
	m.relayMu.Unlock()
}

// SetAdmission installs the elected-stream admission hook. It runs once on the
// leader before a change is relayed or delivered locally, preventing a
// cluster-wide quota from being charged independently by every receiving node.
func (m *Manager) SetAdmission(admit func(tenant.Tenant, Change) bool) {
	m.admitMu.Lock()
	m.admit = admit
	m.admitMu.Unlock()
}

func (m *Manager) SetStatus(status func(string, bool)) {
	m.statusMu.Lock()
	m.status = status
	m.statusMu.Unlock()
}

// SetObserver installs a once-per-node batch observer for change types such as
// database Broadcast that fan out through the hub rather than per subscription.
func (m *Manager) SetObserver(observe func(string, []Change)) {
	m.observeMu.Lock()
	m.observe = observe
	m.observeMu.Unlock()
}

func (m *Manager) Add(ctx context.Context, t tenant.Tenant, id string, resetSlot bool, cb Callback) error {
	return m.add(ctx, t, id, resetSlot, callbackEntry{single: cb})
}

func (m *Manager) AddBatch(ctx context.Context, t tenant.Tenant, id string, resetSlot bool, cb BatchCallback) error {
	return m.add(ctx, t, id, resetSlot, callbackEntry{batch: cb})
}

// AddGroupMember registers a subscription whose batches are delivered through
// g together with the tenant's other members of g.
func (m *Manager) AddGroupMember(ctx context.Context, t tenant.Tenant, id string, resetSlot bool, g Group, member any) error {
	return m.add(ctx, t, id, resetSlot, callbackEntry{group: g, member: member})
}

// SetStats installs a reporter of each replication stream's health. stats is
// nil when this node stops owning, or trying to own, the tenant's stream.
func (m *Manager) SetStats(stats func(tenantID string, stats *StreamStats)) {
	m.hooksMu.Lock()
	m.stats = stats
	m.hooksMu.Unlock()
}

// SetDispatched installs an observer of the batches the stream owner
// delivers: their size and how long after its commit the oldest change of the
// batch was delivered.
func (m *Manager) SetDispatched(dispatched func(tenantID string, changes int, latency time.Duration)) {
	m.hooksMu.Lock()
	m.dispatched = dispatched
	m.hooksMu.Unlock()
}

// SetResetRelay installs the cluster fan-out of stream-reset notices, so that
// subscribers connected to other nodes hear about a reset too.
func (m *Manager) SetResetRelay(relay func(tenantID, reason string) error) {
	m.hooksMu.Lock()
	m.resetRelay = relay
	m.hooksMu.Unlock()
}

func (m *Manager) reportStats(tenantID string, stats *StreamStats) {
	m.hooksMu.RLock()
	report := m.stats
	m.hooksMu.RUnlock()
	if report != nil {
		report(tenantID, stats)
	}
}

func (m *Manager) reportDispatched(tenantID string, changes int, latency time.Duration) {
	m.hooksMu.RLock()
	dispatched := m.dispatched
	m.hooksMu.RUnlock()
	if dispatched != nil {
		dispatched(tenantID, changes, latency)
	}
}

// NotifyReset delivers a stream-reset notice relayed from the stream owner to
// this node's subscribers.
func (m *Manager) NotifyReset(tenantID, reason string) {
	m.mu.Lock()
	worker := m.workers[tenantID]
	m.mu.Unlock()
	var entries []callbackEntry
	if worker != nil {
		entries = worker.entries()
	}
	notifyReset(tenantID, append(entries, m.passiveEntries(tenantID)...), reason)
}

// streamReset reports that the stream restarted past changes it had not
// delivered: through the relay to the cluster's subscribers, and to this
// node's.
func (w *worker) streamReset(reason string) {
	w.manager.hooksMu.RLock()
	relay := w.manager.resetRelay
	w.manager.hooksMu.RUnlock()
	if relay != nil {
		if err := relay(w.tenant.ExternalID, reason); err != nil {
			slog.Warn("relay CDC stream reset failed", "tenant", w.tenant.ExternalID, "error", err)
		}
	}
	notifyReset(w.tenant.ExternalID, append(w.entries(), w.manager.passiveEntries(w.tenant.ExternalID)...), reason)
}

func notifyReset(tenantID string, entries []callbackEntry, reason string) {
	groups, members := groupMembers(entries)
	for _, group := range groups {
		group.StreamReset(tenantID, reason, members[group])
	}
}

// groupMembers collects the entries that belong to a Group, per group in
// first-seen order.
func groupMembers(entries []callbackEntry) ([]Group, map[Group][]any) {
	var groups []Group
	var members map[Group][]any
	for _, entry := range entries {
		if entry.group == nil {
			continue
		}
		if members == nil {
			members = map[Group][]any{}
		}
		if _, ok := members[entry.group]; !ok {
			groups = append(groups, entry.group)
		}
		members[entry.group] = append(members[entry.group], entry.member)
	}
	return groups, members
}

func (m *Manager) add(ctx context.Context, t tenant.Tenant, id string, resetSlot bool, cb callbackEntry) error {
	m.mu.Lock()
	w := m.workers[t.ExternalID]
	if w == nil {
		runCtx, cancel := context.WithCancel(context.Background())
		w = &worker{tenant: t, callbacks: map[string]callbackEntry{}, cancel: cancel, ready: make(chan struct{}), manager: m, done: make(chan struct{}), resetSlot: resetSlot}
		m.workers[t.ExternalID] = w
		go w.run(runCtx)
	}
	w.mu.Lock()
	w.callbacks[id] = cb
	w.mu.Unlock()
	ready := w.ready
	m.mu.Unlock()
	select {
	case <-ready:
		w.mu.RLock()
		err := w.readyErr
		w.mu.RUnlock()
		if err != nil {
			m.discardFailed(t.ExternalID, id, w)
		}
		return err
	case <-time.After(8 * time.Second):
		m.discardFailed(t.ExternalID, id, w)
		return fmt.Errorf("replication startup timeout")
	case <-ctx.Done():
		m.discardFailed(t.ExternalID, id, w)
		return ctx.Err()
	}
}

// Ensure starts or retains this node's elected stream without requiring a
// local client callback. Region placement uses it when subscribers live on
// another Go node.
func (m *Manager) Ensure(ctx context.Context, t tenant.Tenant, resetSlot bool) error {
	return m.Add(ctx, t, "__go_realtime_region_owner__", resetSlot, func(Change) error { return nil })
}

// AddPassive registers a local subscriber whose replication stream is owned
// by another node. EmitTenant and a locally promoted owner both deliver to it.
func (m *Manager) AddPassive(t tenant.Tenant, id string, cb Callback) {
	m.addPassive(t, id, callbackEntry{single: cb})
}

func (m *Manager) AddPassiveBatch(t tenant.Tenant, id string, cb BatchCallback) {
	m.addPassive(t, id, callbackEntry{batch: cb})
}

// AddPassiveGroupMember is AddGroupMember for a stream owned by another node.
func (m *Manager) AddPassiveGroupMember(t tenant.Tenant, id string, g Group, member any) {
	m.addPassive(t, id, callbackEntry{group: g, member: member})
}

func (m *Manager) addPassive(t tenant.Tenant, id string, cb callbackEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.passive[t.ExternalID]
	if entry == nil {
		entry = &passiveTenant{tenant: t, callbacks: map[string]callbackEntry{}}
		m.passive[t.ExternalID] = entry
	}
	entry.tenant = t
	entry.callbacks[id] = cb
}

func (m *Manager) RemovePassive(tenantID, id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.passive[tenantID]
	if entry == nil {
		return
	}
	delete(entry.callbacks, id)
	if len(entry.callbacks) == 0 {
		delete(m.passive, tenantID)
	}
}

// PassiveTenants is a snapshot used by the placement monitor to recover a
// stream after the selected region owner disappears.
func (m *Manager) PassiveTenants() []tenant.Tenant {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]tenant.Tenant, 0, len(m.passive))
	for _, entry := range m.passive {
		if len(entry.callbacks) > 0 {
			out = append(out, entry.tenant)
		}
	}
	return out
}

// ManagedTenants includes both local stream workers and passive subscriptions
// so the region rebalancer can move an owner after topology stabilizes.
func (m *Manager) ManagedTenants() []tenant.Tenant {
	m.mu.Lock()
	defer m.mu.Unlock()
	values := make(map[string]tenant.Tenant, len(m.workers)+len(m.passive))
	for id, worker := range m.workers {
		values[id] = worker.tenant
	}
	for id, entry := range m.passive {
		if len(entry.callbacks) > 0 {
			values[id] = entry.tenant
		}
	}
	out := make([]tenant.Tenant, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	return out
}

func (m *Manager) discardFailed(tenantID, callbackID string, failed *worker) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.workers[tenantID] != failed {
		return
	}
	failed.mu.Lock()
	delete(failed.callbacks, callbackID)
	empty := len(failed.callbacks) == 0
	failed.mu.Unlock()
	if empty {
		failed.cancel()
		delete(m.workers, tenantID)
	}
}

func (m *Manager) Remove(tenantID, id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := m.workers[tenantID]
	if w == nil {
		return
	}
	w.mu.Lock()
	delete(w.callbacks, id)
	empty := len(w.callbacks) == 0
	w.mu.Unlock()
	if empty {
		w.cancel()
		delete(m.workers, tenantID)
	}
}
func (m *Manager) StopTenant(id string) {
	m.mu.Lock()
	w := m.workers[id]
	if w != nil {
		w.cancel()
		delete(m.workers, id)
	}
	m.mu.Unlock()
}
func (m *Manager) Close() {
	m.mu.Lock()
	workers := make([]*worker, 0, len(m.workers))
	for _, w := range m.workers {
		w.cancel()
		workers = append(workers, w)
	}
	m.workers = map[string]*worker{}
	m.passive = map[string]*passiveTenant{}
	m.mu.Unlock()
	for _, w := range workers {
		select {
		case <-w.done:
		case <-time.After(5 * time.Second):
		}
	}
}

func (w *worker) emit(c Change) error {
	return w.emitBatch([]Change{c})
}

func (w *worker) emitBatch(changes []Change) error {
	w.manager.admitMu.RLock()
	admit := w.manager.admit
	w.manager.admitMu.RUnlock()
	admitted := make([]Change, 0, len(changes))
	for _, change := range changes {
		if admit == nil || admit(w.tenant, change) {
			admitted = append(admitted, change)
		}
	}
	if len(admitted) == 0 {
		return nil
	}
	w.manager.relayMu.RLock()
	relay := w.manager.relay
	w.manager.relayMu.RUnlock()
	var relayErr error
	if relay != nil {
		relayErr = relay(w.tenant.ExternalID, admitted)
	}
	if relayErr != nil {
		return relayErr
	}
	w.manager.observeBatch(w.tenant.ExternalID, admitted)
	entries := append(w.entries(), w.manager.passiveEntries(w.tenant.ExternalID)...)
	return invokeEntries(w.tenant.ExternalID, entries, admitted)
}

func (w *worker) emitLocal(c Change) error {
	return w.emitLocalBatch([]Change{c})
}

func (w *worker) emitLocalBatch(changes []Change) error {
	return invokeEntries(w.tenant.ExternalID, w.entries(), changes)
}

func (w *worker) entries() []callbackEntry {
	w.mu.RLock()
	defer w.mu.RUnlock()
	callbacks := make([]callbackEntry, 0, len(w.callbacks))
	for _, cb := range w.callbacks {
		callbacks = append(callbacks, cb)
	}
	return callbacks
}

func (m *Manager) EmitTenant(tenantID string, change Change) error {
	return m.EmitTenantBatch(tenantID, []Change{change})
}

func (m *Manager) EmitTenantBatch(tenantID string, changes []Change) error {
	m.observeBatch(tenantID, changes)
	m.mu.Lock()
	worker := m.workers[tenantID]
	m.mu.Unlock()
	var entries []callbackEntry
	if worker != nil {
		entries = worker.entries()
	}
	entries = append(entries, m.passiveEntries(tenantID)...)
	return invokeEntries(tenantID, entries, changes)
}

func (m *Manager) observeBatch(tenantID string, changes []Change) {
	m.observeMu.RLock()
	observe := m.observe
	m.observeMu.RUnlock()
	if observe != nil {
		observe(tenantID, changes)
	}
}

func (m *Manager) emitPassive(tenantID string, change Change) error {
	return m.emitPassiveBatch(tenantID, []Change{change})
}

func (m *Manager) emitPassiveBatch(tenantID string, changes []Change) error {
	return invokeEntries(tenantID, m.passiveEntries(tenantID), changes)
}

func (m *Manager) passiveEntries(tenantID string) []callbackEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.passive[tenantID]
	if entry == nil {
		return nil
	}
	callbacks := make([]callbackEntry, 0, len(entry.callbacks))
	for _, callback := range entry.callbacks {
		callbacks = append(callbacks, callback)
	}
	return callbacks
}

// invokeEntries delivers one batch: plain callbacks one at a time, and each
// group once with all of its members. The first error stops delivery so the
// stream owner keeps the batch's WAL for replay.
func invokeEntries(tenantID string, entries []callbackEntry, changes []Change) error {
	for _, entry := range entries {
		if entry.group == nil {
			if err := invokeCallback(entry, changes); err != nil {
				return err
			}
		}
	}
	groups, members := groupMembers(entries)
	for _, group := range groups {
		if err := group.DispatchGroup(tenantID, changes, members[group]); err != nil {
			return err
		}
	}
	return nil
}

func invokeCallback(callback callbackEntry, changes []Change) error {
	if callback.batch != nil {
		return callback.batch(changes)
	}
	for _, change := range changes {
		if err := callback.single(change); err != nil {
			return err
		}
	}
	return nil
}

// Connected reports whether this process currently owns an active pgoutput
// stream for the tenant. Standby workers are intentionally reported as false.
func (m *Manager) Connected(tenantID string) bool {
	m.mu.Lock()
	w := m.workers[tenantID]
	m.mu.Unlock()
	if w == nil {
		return false
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.connected
}

func (w *worker) setConnected(value bool) {
	w.mu.Lock()
	changed := w.connected != value
	w.connected = value
	w.mu.Unlock()
	if !changed {
		return
	}
	w.manager.statusMu.RLock()
	status := w.manager.status
	w.manager.statusMu.RUnlock()
	if status != nil {
		status(w.tenant.ExternalID, value)
	}
}

func (w *worker) signalReady(err error) {
	w.readyOnce.Do(func() { w.mu.Lock(); w.readyErr = err; w.mu.Unlock(); close(w.ready) })
}

func (w *worker) run(ctx context.Context) {
	defer close(w.done)
	defer w.manager.reportStats(w.tenant.ExternalID, nil)
	backoff := time.Second
	for ctx.Err() == nil {
		w.streamStart = time.Time{}
		err := w.replicate(ctx, func() { w.signalReady(nil) })
		if err != nil && !errors.Is(err, errStandby) {
			w.signalReady(err)
		}
		if ctx.Err() != nil {
			return
		}
		delay := 500 * time.Millisecond
		if errors.Is(err, errStandby) {
			// Another node streams for this tenant; there is nothing to report.
			w.manager.reportStats(w.tenant.ExternalID, nil)
		} else {
			// The backoff protects a failing database from reconnect storms. A
			// session that streamed for a while was healthy, so the next
			// failure starts over instead of inheriting every earlier one.
			if !w.streamStart.IsZero() && time.Since(w.streamStart) >= healthySession {
				backoff = time.Second
			}
			delay = backoff
			w.manager.reportStats(w.tenant.ExternalID, &StreamStats{})
			slog.Warn("logical replication disconnected", "tenant", w.tenant.ExternalID, "error", err, "retry", backoff)
			if backoff < 30*time.Second {
				backoff *= 2
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (w *worker) replicate(ctx context.Context, started func()) error {
	dsn, err := tenantdb.DSN(w.tenant)
	if err != nil {
		return err
	}
	leader, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer leader.Close(context.Background())
	var elected bool
	lockName := "go_realtime_cdc:" + w.tenant.ExternalID
	if err = leader.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1, 913))`, lockName).Scan(&elected); err != nil {
		return err
	}
	if !elected {
		// The first global subscriber must not report readiness until it has
		// acquired leadership and advanced the idle slot. A retiring leader can
		// hold this lock briefly; reporting ready here would allow a post-join
		// change to be skipped when this worker later acquires the lock and still
		// has resetSlot=true. Later subscribers may rely on the existing leader.
		if !w.resetSlot {
			started()
		}
		return errStandby
	}

	u, err := url.Parse(dsn)
	if err != nil {
		return err
	}
	q := u.Query()
	q.Set("replication", "database")
	u.RawQuery = q.Encode()
	conn, err := pgconn.Connect(ctx, u.String())
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	sys, err := pglogrepl.IdentifySystem(ctx, conn)
	if err != nil {
		return err
	}
	publication := setting(w.tenant, "publication", "supabase_realtime")
	publications, err := ensureBroadcastPublication(ctx, leader, publication)
	if err != nil {
		return fmt.Errorf("ensure database Broadcast publication: %w", err)
	}
	slot := goSlotName(setting(w.tenant, "slot_name", "supabase_realtime_replication_slot"))
	startLSN, lost, err := ensureSlot(ctx, leader, conn, slot, sys.XLogPos, w.resetSlot)
	if err != nil {
		return err
	}
	w.resetSlot = false
	xidRef := nextFullXid(ctx, leader, w.tenant.ExternalID)
	err = pglogrepl.StartReplication(ctx, conn, slot, startLSN, pglogrepl.StartReplicationOptions{PluginArgs: []string{"proto_version '1'", "publication_names '" + strings.ReplaceAll(strings.Join(publications, ","), "'", "''") + "'"}})
	if err != nil {
		return err
	}
	w.streamStart = time.Now()
	w.manager.reportStats(w.tenant.ExternalID, &StreamStats{Streaming: true})
	// Delivery runs on its own goroutine: subscriber authorization is a database
	// round trip, and doing it inline stalled reading the stream so that a busy
	// tenant fell further behind with every transaction. Transactions that
	// queue up while a delivery is in flight are dispatched together.
	session, stop := context.WithCancelCause(ctx)
	d := newDispatcher(w, startLSN)
	go d.run(session, stop)
	// What may be acknowledged. Only complete, delivered transactions: the
	// positions in XLogData are ahead of the commit being received, and
	// acknowledging one can restart a durable slot past a change no client has
	// seen. The dispatcher advances d.acked() once a commit's changes were
	// delivered. Beyond that, a keepalive received between transactions reports
	// how far the server has decoded with nothing further for this stream; once
	// every commit received before it was delivered, that position is
	// acknowledged too (ackTarget). Without it a quiet tenant's slot pins the
	// WAL that every other database on the server writes.
	var (
		inTx       bool          // between Begin and Commit
		lastQueued pglogrepl.LSN // end of the last commit handed to the dispatcher
		idleLSN    pglogrepl.LSN // server position reported between transactions...
		idleAfter  pglogrepl.LSN // ...acknowledgeable once this commit was delivered
		walEnd     pglogrepl.LSN // latest server WAL position seen
	)
	sent, lastStatus, lastWarning := startLSN, time.Now(), time.Time{}
	ackPosition := func() pglogrepl.LSN {
		// PostgreSQL releases before 2025 moved a slot backwards if asked to.
		return max(ackTarget(d.acked(), idleLSN, idleAfter), sent)
	}
	defer func() {
		stop(nil)
		<-d.done
		// Best effort: confirm what was delivered, so that the next session
		// does not deliver it again.
		if pos := ackPosition(); pos > sent {
			_ = conn.Conn().SetWriteDeadline(time.Now().Add(time.Second))
			_ = pglogrepl.SendStandbyStatusUpdate(context.Background(), conn, pglogrepl.StandbyStatusUpdate{WALWritePosition: pos})
		}
	}()
	w.setConnected(true)
	defer w.setConnected(false)
	if lost != "" {
		slog.Error("PostgreSQL changes may have been lost: the stream could not resume from its last acknowledged position", "tenant", w.tenant.ExternalID, "reason", lost, "lsn", startLSN)
		if err = d.enqueue(session, pendingTx{reset: lost}, nil); err != nil {
			return sessionError(session, err)
		}
	}
	started()
	relations := map[uint32]*pglogrepl.RelationMessage{}
	types := pgtype.NewMap()
	commitTime := time.Now().UTC()
	var xid uint64
	// pgoutput protocol v1 (without streaming=true) exposes only committed
	// transactions. Flush large committed transactions in bounded chunks while
	// retaining commit-only LSN acknowledgement; a disconnect can therefore
	// redeliver a flushed chunk, but cannot lose an acknowledged change.
	pending := newChangeBuffer(pollMaxChanges(w.tenant), 16<<20)
	reply := false
	status := func() error {
		pos := ackPosition()
		if err := pglogrepl.SendStandbyStatusUpdate(session, conn, pglogrepl.StandbyStatusUpdate{WALWritePosition: pos}); err != nil {
			return err
		}
		sent, lastStatus, reply = pos, time.Now(), false
		stats := StreamStats{Streaming: true, Behind: d.behind()}
		if walEnd > pos {
			stats.LagBytes = int64(walEnd - pos)
		}
		w.manager.reportStats(w.tenant.ExternalID, &stats)
		if (stats.LagBytes > lagWarningBytes || stats.Behind > lagWarningDelay) && time.Since(lastWarning) > lagWarningInterval {
			lastWarning = time.Now()
			slog.Warn("PostgreSQL changes are falling behind", "tenant", w.tenant.ExternalID, "lag_bytes", stats.LagBytes, "behind", stats.Behind.String(), "queued_changes", d.queued())
		}
		return nil
	}
	queue := func(tx pendingTx) error { return d.enqueue(session, tx, status) }
	for session.Err() == nil {
		if since := time.Since(lastStatus); reply || since >= standbyStatusInterval ||
			since >= ackFlushInterval && d.acked() > sent ||
			since >= idleFlushInterval && ackPosition() > sent {
			if err := status(); err != nil {
				return sessionError(session, err)
			}
		}
		recvCtx, cancel := context.WithTimeout(session, receivePoll)
		raw, err := conn.ReceiveMessage(recvCtx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) && session.Err() == nil {
				continue
			}
			return sessionError(session, err)
		}
		if pgerr, ok := raw.(*pgproto3.ErrorResponse); ok {
			return fmt.Errorf("postgres replication: %s", pgerr.Message)
		}
		copyData, ok := raw.(*pgproto3.CopyData)
		if !ok || len(copyData.Data) == 0 {
			continue
		}
		switch copyData.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			msg, err := pglogrepl.ParsePrimaryKeepaliveMessage(copyData.Data[1:])
			if err != nil {
				return err
			}
			if msg.ServerWALEnd > walEnd {
				walEnd = msg.ServerWALEnd
			}
			if !inTx && msg.ServerWALEnd > idleLSN {
				idleLSN, idleAfter = msg.ServerWALEnd, lastQueued
			}
			if msg.ReplyRequested {
				reply = true
			}
		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(copyData.Data[1:])
			if err != nil {
				return err
			}
			if xld.ServerWALEnd > walEnd {
				walEnd = xld.ServerWALEnd
			}
			logical, err := pglogrepl.Parse(xld.WALData)
			if err != nil {
				return err
			}
			var change *Change
			switch msg := logical.(type) {
			case *pglogrepl.BeginMessage:
				inTx = true
				commitTime = msg.CommitTime.UTC()
				xid = fullXid(xidRef, msg.Xid)
				if xid > xidRef {
					xidRef = xid
				}
				pending.Reset()
			case *pglogrepl.RelationMessage:
				if err := loadRelationTypes(ctx, leader, types, msg); err != nil {
					slog.Warn("failed to load PostgreSQL derived types", "tenant", w.tenant.ExternalID, "relation", msg.Namespace+"."+msg.RelationName, "error", err)
				}
				relations[msg.RelationID] = msg
			case *pglogrepl.InsertMessage:
				rel := relations[msg.RelationID]
				if rel == nil {
					return fmt.Errorf("INSERT references unknown relation %d", msg.RelationID)
				}
				value := makeChange("INSERT", rel, nil, 0, msg.Tuple, types, commitTime)
				change = &value
			case *pglogrepl.UpdateMessage:
				rel := relations[msg.RelationID]
				if rel == nil {
					return fmt.Errorf("UPDATE references unknown relation %d", msg.RelationID)
				}
				value := makeChange("UPDATE", rel, msg.OldTuple, msg.OldTupleType, msg.NewTuple, types, commitTime)
				change = &value
			case *pglogrepl.DeleteMessage:
				rel := relations[msg.RelationID]
				if rel == nil {
					return fmt.Errorf("DELETE references unknown relation %d", msg.RelationID)
				}
				value := makeChange("DELETE", rel, msg.OldTuple, msg.OldTupleType, nil, types, commitTime)
				change = &value
			case *pglogrepl.TruncateMessage:
				// The pinned native v2.111.1 public PostgreSQL Changes path does
				// not deliver TRUNCATE to channel subscribers, even though its
				// lower-level decoder understands the record. Keep the relation
				// state and WAL position, but intentionally publish no client event.
				_ = msg
			case *pglogrepl.CommitMessage:
				chunk := pending.Drain()
				if err = queue(pendingTx{changes: chunk, bytes: pending.lastBytes, endLSN: msg.TransactionEndLSN, commit: commitTime}); err != nil {
					return sessionError(session, err)
				}
				lastQueued, inTx = msg.TransactionEndLSN, false
			}
			if change != nil {
				change.Xid = xid
				if chunk := pending.Add(*change); chunk != nil {
					if err = queue(pendingTx{changes: chunk, bytes: pending.lastBytes, commit: commitTime}); err != nil {
						return sessionError(session, err)
					}
				}
			}
		}
	}
	return sessionError(session, session.Err())
}

// Replication protocol pacing. A commit is acknowledged once its changes were
// delivered: promptly while deliveries complete, and at least every
// standbyStatusInterval (well inside wal_sender_timeout) even while delivery
// is backed up, so a slow tenant is never disconnected for silence. Progress
// that is only the server's position while this stream is idle is reported
// less eagerly.
const (
	standbyStatusInterval = 10 * time.Second
	ackFlushInterval      = 100 * time.Millisecond
	idleFlushInterval     = time.Second
	receivePoll           = 500 * time.Millisecond
	lagWarningBytes       = 64 << 20
	lagWarningDelay       = 10 * time.Second
	lagWarningInterval    = time.Minute
	healthySession        = 30 * time.Second
)

// ackTarget returns the position to acknowledge: the end of the last delivered
// commit, or the later position the server reported between transactions once
// every commit received before that report (the last one ending at idleAfter)
// was delivered.
func ackTarget(delivered, idleLSN, idleAfter pglogrepl.LSN) pglogrepl.LSN {
	if idleLSN > delivered && delivered >= idleAfter {
		return idleLSN
	}
	return delivered
}

// sessionError prefers the reason the dispatcher stopped the session (a
// delivery failure, which must replay from the last acknowledged commit) over
// the receive error that cancellation produced.
func sessionError(session context.Context, err error) error {
	if cause := context.Cause(session); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return err
}

// The dispatcher's queue bounds the decoded changes waiting for delivery. When
// it is full the stream owner stops reading WAL, which PostgreSQL retains in
// the slot, instead of growing memory without bound.
const (
	maxQueuedBytes     = 64 << 20
	maxQueuedTxs       = 4096
	maxDispatchChanges = 512
)

// blockedKeepalive is how often a stream owner waiting on a full delivery
// queue still reports its position to the server (a variable for tests).
var blockedKeepalive = 5 * time.Second

// pendingTx is a decoded transaction, or a bounded chunk of a large one,
// waiting for delivery. An item with reset set carries no changes: it is the
// notice that the stream restarted past undelivered changes.
type pendingTx struct {
	changes []Change
	bytes   int
	endLSN  pglogrepl.LSN // commit end LSN; zero for a chunk of a transaction still being decoded
	commit  time.Time
	reset   string
}

type dispatcher struct {
	w        *worker
	queue    chan pendingTx
	space    chan struct{}
	bytes    atomic.Int64
	changes  atomic.Int64
	ack      atomic.Uint64
	inflight atomic.Int64 // commit time (Unix ns) of the oldest change being delivered; zero when idle
	done     chan struct{}
}

func newDispatcher(w *worker, start pglogrepl.LSN) *dispatcher {
	d := &dispatcher{w: w, queue: make(chan pendingTx, maxQueuedTxs), space: make(chan struct{}, 1), done: make(chan struct{})}
	d.ack.Store(uint64(start))
	return d
}

// acked is the end of the last commit whose changes were all delivered.
func (d *dispatcher) acked() pglogrepl.LSN { return pglogrepl.LSN(d.ack.Load()) }

// behind is the age of the oldest change not yet delivered, by its commit
// timestamp; zero when nothing is being delivered.
func (d *dispatcher) behind() time.Duration {
	if at := d.inflight.Load(); at != 0 {
		return max(time.Since(time.Unix(0, at)), 0)
	}
	return 0
}

func (d *dispatcher) queued() int64 { return d.changes.Load() }

// enqueue hands a transaction to the dispatcher. While the queue is full it
// waits, calling keepalive periodically so the replication connection stays up.
func (d *dispatcher) enqueue(ctx context.Context, tx pendingTx, keepalive func() error) error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		if d.bytes.Load() < maxQueuedBytes {
			select {
			case d.queue <- tx:
				d.bytes.Add(int64(tx.bytes))
				d.changes.Add(int64(len(tx.changes)))
				return nil
			default:
			}
		}
		if timer == nil {
			timer = time.NewTimer(blockedKeepalive)
		} else {
			timer.Reset(blockedKeepalive)
		}
		select {
		case <-d.space:
		case <-timer.C:
			if keepalive != nil {
				if err := keepalive(); err != nil {
					return err
				}
			}
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// run delivers queued transactions in commit order, coalescing whatever queued
// up during the previous delivery into one batch, and advances the
// acknowledgement once a batch was delivered. A delivery error stops the
// session so the stream restarts from the last acknowledged commit.
func (d *dispatcher) run(ctx context.Context, fail context.CancelCauseFunc) {
	defer close(d.done)
	var carried *pendingTx
	for {
		var tx pendingTx
		if carried != nil {
			tx, carried = *carried, nil
		} else {
			select {
			case <-ctx.Done():
				return
			case tx = <-d.queue:
			}
		}
		if tx.reset != "" {
			d.w.streamReset(tx.reset)
			continue
		}
		batch, end, oldest := tx.changes, tx.endLSN, tx.commit
		freed, count := tx.bytes, len(tx.changes)
	coalesce:
		for len(batch) < maxDispatchChanges {
			select {
			case next := <-d.queue:
				if next.reset != "" {
					carried = &next
					break coalesce
				}
				batch = append(batch, next.changes...)
				freed += next.bytes
				count += len(next.changes)
				if next.endLSN > end {
					end = next.endLSN
				}
			default:
				break coalesce
			}
		}
		d.bytes.Add(-int64(freed))
		d.changes.Add(-int64(count))
		select {
		case d.space <- struct{}{}:
		default:
		}
		if len(batch) > 0 {
			if !oldest.IsZero() {
				d.inflight.Store(oldest.UnixNano())
			}
			if err := d.w.flushChanges(batch); err != nil {
				// inflight stays set: the stream is stuck on this batch until the
				// session restarts.
				fail(err)
				return
			}
			var latency time.Duration
			if !oldest.IsZero() {
				latency = max(time.Since(oldest), 0)
			}
			d.inflight.Store(0)
			d.w.manager.reportDispatched(d.w.tenant.ExternalID, len(batch), latency)
		}
		if end > 0 {
			d.ack.Store(uint64(end))
		}
	}
}

// fullXid widens the 32-bit transaction id pgoutput sends to the 64-bit id
// nearest ref, as PostgreSQL's FullXidRelativeTo does. A zero ref (unknown)
// yields zero.
func fullXid(ref uint64, xid uint32) uint64 {
	if ref == 0 || xid == 0 {
		return 0
	}
	full := int64(ref) + int64(int32(xid-uint32(ref)))
	if full <= 0 {
		return 0
	}
	return uint64(full)
}

// nextFullXid reads the server's next 64-bit transaction id, the reference
// fullXid widens stream transaction ids against.
func nextFullXid(ctx context.Context, conn *pgx.Conn, tenantID string) uint64 {
	var next string
	if err := conn.QueryRow(ctx, `SELECT pg_snapshot_xmax(pg_current_snapshot())::text`).Scan(&next); err != nil {
		slog.Warn("cannot read the current transaction id; hidden PostgreSQL changes fall back to fixed RLS rechecks", "tenant", tenantID, "error", err)
		return 0
	}
	value, err := strconv.ParseUint(next, 10, 64)
	if err != nil {
		return 0
	}
	return value
}

const defaultPollMaxChanges = 100

type changeBuffer struct {
	maxChanges int
	maxBytes   int
	bytes      int
	lastBytes  int // estimated size of the chunk the last Drain returned
	changes    []Change
}

func newChangeBuffer(maxChanges, maxBytes int) *changeBuffer {
	if maxChanges < 1 {
		maxChanges = defaultPollMaxChanges
	}
	if maxBytes < 1 {
		maxBytes = 16 << 20
	}
	return &changeBuffer{maxChanges: maxChanges, maxBytes: maxBytes, changes: make([]Change, 0, min(maxChanges, 128))}
}

func (b *changeBuffer) Add(change Change) []Change {
	raw, _ := json.Marshal(change)
	b.changes = append(b.changes, change)
	b.bytes += len(raw)
	if len(b.changes) < b.maxChanges && b.bytes < b.maxBytes {
		return nil
	}
	return b.Drain()
}

func (b *changeBuffer) Drain() []Change {
	b.lastBytes = b.bytes
	if len(b.changes) == 0 {
		b.bytes = 0
		return nil
	}
	changes := b.changes
	b.changes = make([]Change, 0, min(b.maxChanges, 128))
	b.bytes = 0
	return changes
}

func (b *changeBuffer) Reset() {
	b.changes = b.changes[:0]
	b.bytes = 0
}

func (w *worker) flushChanges(changes []Change) error {
	const relayBatchSize = 128
	for start := 0; start < len(changes); start += relayBatchSize {
		end := start + relayBatchSize
		if end > len(changes) {
			end = len(changes)
		}
		if err := w.emitBatch(changes[start:end]); err != nil {
			return fmt.Errorf("relay CDC batch: %w", err)
		}
	}
	return nil
}

func pollMaxChanges(t tenant.Tenant) int {
	settings, ok := t.PostgresSettings()
	if !ok {
		return defaultPollMaxChanges
	}
	value, ok := settings["poll_max_changes"]
	if !ok {
		return defaultPollMaxChanges
	}
	var parsed int
	switch value := value.(type) {
	case int:
		parsed = value
	case int32:
		parsed = int(value)
	case int64:
		parsed = int(value)
	case float64:
		parsed = int(value)
	case json.Number:
		parsed, _ = strconv.Atoi(value.String())
	case string:
		parsed, _ = strconv.Atoi(value)
	}
	if parsed < 1 {
		return defaultPollMaxChanges
	}
	return parsed
}

const broadcastPublication = "supabase_realtime_messages_publication"

// ensureBroadcastPublication mirrors the native Broadcast Changes replication
// connection. Native tenant schemas intentionally keep realtime.messages out of
// the user-configured postgres_changes publication and expose it through a
// dedicated publication instead. Locally-created Go schemas may already publish
// the table through the configured publication, in which case a second
// publication is unnecessary.
func ensureBroadcastPublication(ctx context.Context, conn *pgx.Conn, publication string) ([]string, error) {
	var alreadyPublished bool
	err := conn.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1
		FROM pg_publication_tables
		WHERE pubname=$1 AND schemaname='realtime' AND tablename='messages')`, publication).Scan(&alreadyPublished)
	if err != nil {
		return nil, err
	}
	if alreadyPublished {
		return []string{publication}, nil
	}

	var exists bool
	if err = conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname=$1)`, broadcastPublication).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		if _, err = conn.Exec(ctx, `CREATE PUBLICATION `+pgx.Identifier{broadcastPublication}.Sanitize()+` FOR TABLE realtime.messages`); err != nil {
			return nil, err
		}
	} else {
		rows, queryErr := conn.Query(ctx, `SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname=$1`, broadcastPublication)
		if queryErr != nil {
			return nil, queryErr
		}
		valid := false
		unexpected := false
		for rows.Next() {
			var schema, table string
			if scanErr := rows.Scan(&schema, &table); scanErr != nil {
				rows.Close()
				return nil, scanErr
			}
			if schema == "realtime" && (table == "messages" || strings.HasPrefix(table, "messages_")) {
				valid = true
			} else {
				unexpected = true
			}
		}
		if err = rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
		if !valid || unexpected {
			if _, err = conn.Exec(ctx, `ALTER PUBLICATION `+pgx.Identifier{broadcastPublication}.Sanitize()+` SET TABLE realtime.messages`); err != nil {
				return nil, err
			}
		}
	}
	return []string{publication, broadcastPublication}, nil
}

var errStandby = errors.New("another node owns the tenant CDC stream")

type replicationSlotState struct {
	plugin             string
	confirmedFlushLSN  *string
	active             bool
	walStatus          string
	invalidationReason string
}

// replicationSlotNeedsRecreate reports states in which PostgreSQL can no
// longer serve the slot's confirmed WAL position. pg_replication_slots gained
// wal_status/invalidation_reason after the original slot implementation; the
// query below reads them through to_jsonb so older supported PostgreSQL
// versions simply report empty values.
func replicationSlotNeedsRecreate(state replicationSlotState) bool {
	return strings.EqualFold(state.walStatus, "lost") || strings.TrimSpace(state.invalidationReason) != ""
}

func loadReplicationSlotState(ctx context.Context, conn *pgx.Conn, slot string) (replicationSlotState, bool, error) {
	var state replicationSlotState
	err := conn.QueryRow(ctx, `
SELECT plugin, confirmed_flush_lsn::text, active,
       COALESCE(to_jsonb(pg_replication_slots)->>'wal_status',''),
       COALESCE(to_jsonb(pg_replication_slots)->>'invalidation_reason','')
FROM pg_replication_slots
WHERE slot_name=$1`, slot).Scan(
		&state.plugin, &state.confirmedFlushLSN, &state.active,
		&state.walStatus, &state.invalidationReason,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return replicationSlotState{}, false, nil
	}
	if err != nil {
		return replicationSlotState{}, false, err
	}
	return state, true, nil
}

func dropAndCreateSlot(ctx context.Context, leader *pgx.Conn, replication *pgconn.PgConn, slot string, reason string) (pglogrepl.LSN, error) {
	if _, err := leader.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, slot); err != nil {
		return 0, fmt.Errorf("drop %s replication slot %s: %w", reason, slot, err)
	}
	return createSlot(ctx, replication, slot)
}

// ensureSlot returns the position to stream from. When a stream that was
// already delivering (reset false) cannot resume where it left off, because
// PostgreSQL dropped the slot or removed its WAL (max_slot_wal_keep_size), the
// slot is recreated at the current position and lost says what happened: the
// changes committed in between can no longer be delivered.
func ensureSlot(ctx context.Context, leader *pgx.Conn, replication *pgconn.PgConn, slot string, fallback pglogrepl.LSN, reset bool) (lsn pglogrepl.LSN, lost string, err error) {
	state, found, err := loadReplicationSlotState(ctx, leader, slot)
	if err != nil {
		return 0, "", err
	}
	if !found {
		lsn, err = createSlot(ctx, replication, slot)
		if err != nil || reset {
			return lsn, "", err
		}
		return lsn, fmt.Sprintf("replication slot %s was missing and has been recreated", slot), nil
	}
	if state.plugin != "pgoutput" {
		return 0, "", fmt.Errorf("replication slot %s uses plugin %s, expected pgoutput", slot, state.plugin)
	}
	if replicationSlotNeedsRecreate(state) {
		if state.active {
			return 0, "", fmt.Errorf("replication slot %s is invalid but still active", slot)
		}
		// PostgreSQL marks a slot lost after its restart LSN is removed from
		// pg_wal. pg_replication_slot_advance cannot repair such a slot; drop it
		// and start a fresh durable stream from the current consistent point.
		lsn, err = dropAndCreateSlot(ctx, leader, replication, slot, "invalid")
		if err != nil || reset {
			return lsn, "", err
		}
		reason := strings.TrimSpace(state.invalidationReason)
		if reason == "" {
			reason = "wal_status " + state.walStatus
		}
		return lsn, fmt.Sprintf("replication slot %s was invalidated (%s) and has been recreated", slot, reason), nil
	}
	if reset {
		var currentText string
		if err := leader.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&currentText); err != nil {
			return 0, "", err
		}
		current, parseErr := pglogrepl.ParseLSN(currentText)
		if parseErr != nil {
			return 0, "", parseErr
		}
		if state.confirmedFlushLSN != nil && *state.confirmedFlushLSN != "" {
			confirmedLSN, confirmedErr := pglogrepl.ParseLSN(*state.confirmedFlushLSN)
			if confirmedErr != nil {
				return 0, "", confirmedErr
			}
			// A restored or reused test database can contain a slot position from
			// WAL that is ahead of the current server. With no global consumers,
			// recreating the Go-owned slot is the only safe way to recover; trying
			// to advance it backwards fails and starting at the future LSN stalls.
			if confirmedLSN > current {
				if state.active {
					return 0, "", fmt.Errorf("future replication slot %s is still active", slot)
				}
				lsn, err = dropAndCreateSlot(ctx, leader, replication, slot, "future")
				return lsn, "", err
			}
		}
		var advanced string
		if err := leader.QueryRow(ctx, `SELECT end_lsn::text FROM pg_replication_slot_advance($1, pg_current_wal_lsn())`, slot).Scan(&advanced); err != nil {
			return 0, "", fmt.Errorf("advance idle replication slot %s: %w", slot, err)
		}
		lsn, parseErr := pglogrepl.ParseLSN(advanced)
		if parseErr != nil {
			return 0, "", parseErr
		}
		return lsn, "", nil
	}
	if state.confirmedFlushLSN != nil && *state.confirmedFlushLSN != "" {
		lsn, parseErr := pglogrepl.ParseLSN(*state.confirmedFlushLSN)
		if parseErr == nil {
			return lsn, "", nil
		}
	}
	return fallback, "", nil
}

func createSlot(ctx context.Context, replication *pgconn.PgConn, slot string) (pglogrepl.LSN, error) {
	result, err := pglogrepl.CreateReplicationSlot(ctx, replication, slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{})
	if err != nil {
		return 0, fmt.Errorf("create durable replication slot %s: %w", slot, err)
	}
	lsn, err := pglogrepl.ParseLSN(result.ConsistentPoint)
	if err != nil {
		return 0, err
	}
	return lsn, nil
}

func goSlotName(base string) string {
	base = sanitize(base)
	if len(base) > 60 {
		base = base[:60]
	}
	return base + "_go"
}

// Teardown stops local consumption and drops the Go-owned durable slot, as the
// native tenant delete endpoint does for its own slot.
func (m *Manager) Teardown(ctx context.Context, t tenant.Tenant) error {
	m.mu.Lock()
	w := m.workers[t.ExternalID]
	if w != nil {
		w.cancel()
		delete(m.workers, t.ExternalID)
	}
	m.mu.Unlock()
	if w != nil {
		select {
		case <-w.done:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return fmt.Errorf("timed out stopping tenant CDC")
		}
	}
	dsn, err := tenantdb.DSN(t)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	slot := goSlotName(setting(t, "slot_name", "supabase_realtime_replication_slot"))
	for {
		var active bool
		err = conn.QueryRow(ctx, `SELECT active FROM pg_replication_slots WHERE slot_name=$1`, slot).Scan(&active)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if !active {
			_, err = conn.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, slot)
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("replication slot %s is still active on another node: %w", slot, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// AdvanceIdleSlot releases WAL retained after the last cluster-wide CDC
// subscriber disconnects. It takes the same tenant advisory lock as the
// replication leader, so it cannot advance underneath an active consumer.
// A concurrently arriving subscriber either starts after this maintenance or
// keeps the lock busy until this best-effort operation times out.
func (m *Manager) AdvanceIdleSlot(ctx context.Context, t tenant.Tenant) error {
	dsn, err := tenantdb.DSN(t)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	lockName := "go_realtime_cdc:" + t.ExternalID
	if _, err = conn.Exec(ctx, `SELECT pg_advisory_lock(hashtextextended($1, 913))`, lockName); err != nil {
		return err
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock(hashtextextended($1, 913))`, lockName)
	}()

	slot := goSlotName(setting(t, "slot_name", "supabase_realtime_replication_slot"))
	state, found, err := loadReplicationSlotState(ctx, conn, slot)
	if err != nil {
		return err
	}
	if !found || state.active {
		return nil
	}
	if replicationSlotNeedsRecreate(state) {
		if _, err = conn.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, slot); err != nil {
			return fmt.Errorf("drop invalid idle replication slot %s: %w", slot, err)
		}
		return nil
	}
	var future bool
	if err = conn.QueryRow(ctx, `SELECT COALESCE(confirmed_flush_lsn > pg_current_wal_lsn(),false) FROM pg_replication_slots WHERE slot_name=$1`, slot).Scan(&future); err != nil {
		return err
	}
	if future {
		_, err = conn.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, slot)
		if err != nil {
			return fmt.Errorf("drop future idle replication slot %s: %w", slot, err)
		}
		return nil
	}
	var advanced string
	if err = conn.QueryRow(ctx, `SELECT end_lsn::text FROM pg_replication_slot_advance($1, pg_current_wal_lsn())`, slot).Scan(&advanced); err != nil {
		return fmt.Errorf("advance idle replication slot %s: %w", slot, err)
	}
	return nil
}

func makeChange(event string, rel *pglogrepl.RelationMessage, oldTuple *pglogrepl.TupleData, oldTupleType uint8, newTuple *pglogrepl.TupleData, types *pgtype.Map, at time.Time) Change {
	var errs []string
	old, es := decodeTuple(rel, oldTuple, types)
	errs = append(errs, es...)
	if oldTupleType == pglogrepl.DeleteMessageTupleTypeKey {
		restrictToReplicaIdentity(old, rel)
	}
	newRow, es := decodeTuple(rel, newTuple, types)
	errs = append(errs, es...)
	columns := make([]Column, 0, len(rel.Columns))
	for _, col := range rel.Columns {
		name := fmt.Sprint(col.DataType)
		if typ, ok := types.TypeForOID(col.DataType); ok {
			name = typ.Name
		}
		columns = append(columns, Column{Name: col.Name, Type: name, Key: col.Flags&1 != 0})
	}
	return Change{Schema: rel.Namespace, Table: rel.RelationName, CommitTimestamp: at.Format("2006-01-02T15:04:05.000Z"), EventType: event, Columns: columns, New: newRow, Old: old, Errors: errs}
}

func restrictToReplicaIdentity(row map[string]any, rel *pglogrepl.RelationMessage) {
	for _, column := range rel.Columns {
		if column.Flags&1 == 0 {
			delete(row, column.Name)
		}
	}
}

func decodeTuple(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData, types *pgtype.Map) (map[string]any, []string) {
	out := map[string]any{}
	if tuple == nil {
		return out, nil
	}
	errs := []string{}
	for i, col := range tuple.Columns {
		if i >= len(rel.Columns) {
			break
		}
		name := rel.Columns[i].Name
		switch col.DataType {
		case 'n':
			out[name] = nil
		case 'u':
			continue
		case 't', 'b':
			if typ, ok := types.TypeForOID(rel.Columns[i].DataType); ok {
				if rel.Namespace == "realtime" && (rel.RelationName == "messages" || strings.HasPrefix(rel.RelationName, "messages_")) && name == "payload" && (typ.Name == "json" || typ.Name == "jsonb") {
					// Native's dedicated Broadcast decoder keeps JSON payloads as
					// PostgreSQL's canonical text. Preserve it for byte-accurate
					// payload-size accounting and user Broadcast delivery.
					out[name] = string(col.Data)
					continue
				}
				v, err := decodeValue(types, typ, rel.Columns[i].DataType, col.Data)
				if err == nil {
					out[name] = normalizeValue(v)
				} else {
					out[name] = string(col.Data)
					errs = append(errs, err.Error())
				}
			} else {
				out[name] = string(col.Data)
			}
		}
	}
	return out, errs
}

func loadRelationTypes(ctx context.Context, conn *pgx.Conn, types *pgtype.Map, rel *pglogrepl.RelationMessage) error {
	missing := make([]uint32, 0, len(rel.Columns))
	seen := map[uint32]bool{}
	for _, column := range rel.Columns {
		if _, ok := types.TypeForOID(column.DataType); !ok && !seen[column.DataType] {
			seen[column.DataType] = true
			missing = append(missing, column.DataType)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	rows, err := conn.Query(ctx, `SELECT pg_type.oid,
		CASE WHEN pg_type_is_visible(pg_type.oid) THEN typname ELSE nspname||'.'||typname END,
		typname, typtype::text, typelem
		FROM pg_type JOIN pg_namespace ON pg_namespace.oid=pg_type.typnamespace
		WHERE pg_type.oid=ANY($1) ORDER BY pg_type.oid`, missing)
	if err != nil {
		return err
	}
	typeInfo := map[uint32]string{}
	derivedNames := make([]string, 0, len(missing))
	for rows.Next() {
		var oid, elementOID uint32
		var loadName, wireName string
		var kind string
		if err = rows.Scan(&oid, &loadName, &wireName, &kind, &elementOID); err != nil {
			rows.Close()
			return err
		}
		typeInfo[oid] = wireName
		if kind == "c" || kind == "d" || kind == "e" || kind == "r" || kind == "m" || kind == "b" && elementOID != 0 {
			derivedNames = append(derivedNames, loadName)
		}
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if len(typeInfo) == 0 {
		return nil
	}
	var loadErr error
	if len(derivedNames) > 0 {
		var loaded []*pgtype.Type
		loaded, loadErr = conn.LoadTypes(ctx, derivedNames)
		if loadErr == nil {
			for _, typ := range loaded {
				types.RegisterType(typ)
			}
		}
	}
	// Some PostgreSQL base types intentionally have no pgx codec (notably
	// timetz). Preserve both their canonical pgoutput text and native type name.
	for oid, name := range typeInfo {
		if _, ok := types.TypeForOID(oid); !ok {
			types.RegisterType(&pgtype.Type{Name: name, OID: oid, Codec: pgtype.TextCodec{}})
		}
	}
	return loadErr
}

func decodeValue(types *pgtype.Map, typ *pgtype.Type, oid uint32, data []byte) (any, error) {
	switch typ.Codec.(type) {
	case *pgtype.RangeCodec, *pgtype.MultirangeCodec:
		// PostgreSQL's to_jsonb representation, used by native Realtime, is the
		// canonical textual representation rather than codec internals.
		return string(data), nil
	case pgtype.DateCodec, pgtype.TimeCodec, pgtype.IntervalCodec:
		// Native casts wal2json text back to the PostgreSQL type and then calls
		// to_jsonb. For these temporal types its JSON value is their canonical
		// PostgreSQL text, not pgx's internal struct/time representation.
		return string(data), nil
	case *pgtype.ArrayCodec:
		var array pgtype.Array[any]
		plan := types.PlanScan(oid, pgtype.TextFormatCode, &array)
		if plan == nil {
			return nil, fmt.Errorf("cannot scan PostgreSQL array OID %d", oid)
		}
		if err := plan.Scan(data, &array); err != nil {
			return nil, err
		}
		return reshapeArray(array.Elements, array.Dims), nil
	default:
		return typ.Codec.DecodeValue(types, oid, pgtype.TextFormatCode, data)
	}
}

func reshapeArray(elements []any, dimensions []pgtype.ArrayDimension) any {
	if len(dimensions) <= 1 {
		out := make([]any, len(elements))
		for i, value := range elements {
			out[i] = normalizeValue(value)
		}
		return out
	}
	stride := 1
	for _, dimension := range dimensions[1:] {
		stride *= int(dimension.Length)
	}
	length := int(dimensions[0].Length)
	out := make([]any, length)
	for i := 0; i < length; i++ {
		start := i * stride
		end := start + stride
		out[i] = reshapeArray(elements[start:end], dimensions[1:])
	}
	return out
}

func normalizeValue(value any) any {
	switch value := value.(type) {
	case [16]byte:
		return uuid.UUID(value).String()
	case []any:
		for i := range value {
			value[i] = normalizeValue(value[i])
		}
		return value
	case map[string]any:
		for key := range value {
			value[key] = normalizeValue(value[key])
		}
		return value
	default:
		return value
	}
}

func setting(t tenant.Tenant, key, fallback string) string {
	s, ok := t.PostgresSettings()
	if ok {
		if v, ok := s[key].(string); ok && v != "" {
			return v
		}
	}
	return fallback
}
func sanitize(v string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(v) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	s := b.String()
	if len(s) > 63 {
		s = s[:63]
	}
	return s
}
