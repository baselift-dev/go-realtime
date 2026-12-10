package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/supabase-community/go-realtime/internal/pgconfig"
)

type Event struct {
	Seq      int64 `json:"-"`
	ID       string
	Source   string
	Kind     string
	TenantID string
	Channel  string
	Private  bool
	SenderID string
	Event    string
	Encoding byte
	Payload  json.RawMessage
	Metadata []byte
	Binary   []byte
}

type NodeStatus struct {
	ID       string
	Region   string
	LastSeen time.Time
}

type Bus struct {
	nodeID             string
	region             string
	pool               *pgxpool.Pool
	eventsTable        string
	nodesTable         string
	presenceTable      string
	connectionsTable   string
	rateLimitsTable    string
	cdcSubsTable       string
	cdcStatusTable     string
	notifyChannel      string
	heartbeatInterval  time.Duration
	nodeTimeout        time.Duration
	cancel             context.CancelFunc
	done               chan struct{}
	publishQueue       chan Event
	publishDone        chan struct{}
	handle             func(Event) error
	desiredMu          sync.Mutex
	desiredPresence    map[string]Event
	desiredConnections map[string]string
	desiredCDCSubs     map[string]string
	desiredCDCStatus   map[string]bool
	rateMu             sync.Mutex
	rateLeases         map[string]rateLease
	eventFloor         int64
	eventCursor        int64
	seenEvents         map[string]int64
}

type rateLease struct {
	bucket    int64
	remaining int
}

func New(ctx context.Context, databaseURL, schema, region, ipVersion, afterConnectQuery string, heartbeatInterval, nodeTimeout time.Duration, handle func(Event) error) (*Bus, error) {
	if !identifier(schema) {
		return nil, fmt.Errorf("invalid cluster schema")
	}
	if heartbeatInterval < 100*time.Millisecond || nodeTimeout < 2*heartbeatInterval {
		return nil, fmt.Errorf("invalid cluster heartbeat or node timeout")
	}
	poolConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	if err = pgconfig.ForceIPVersion(poolConfig, ipVersion); err != nil {
		return nil, err
	}
	if strings.TrimSpace(afterConnectQuery) != "" {
		poolConfig.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			_, err := conn.Exec(ctx, afterConnectQuery)
			return err
		}
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256([]byte(schema))
	b := &Bus{
		nodeID:             uuid.NewString(),
		region:             region,
		pool:               pool,
		eventsTable:        pgx.Identifier{schema, "go_cluster_events"}.Sanitize(),
		nodesTable:         pgx.Identifier{schema, "go_cluster_nodes"}.Sanitize(),
		presenceTable:      pgx.Identifier{schema, "go_cluster_presence"}.Sanitize(),
		connectionsTable:   pgx.Identifier{schema, "go_cluster_connections"}.Sanitize(),
		rateLimitsTable:    pgx.Identifier{schema, "go_cluster_rate_limits"}.Sanitize(),
		cdcSubsTable:       pgx.Identifier{schema, "go_cluster_cdc_subscriptions"}.Sanitize(),
		cdcStatusTable:     pgx.Identifier{schema, "go_cluster_cdc_status"}.Sanitize(),
		notifyChannel:      "go_rt_" + hex.EncodeToString(digest[:12]),
		heartbeatInterval:  heartbeatInterval,
		nodeTimeout:        nodeTimeout,
		done:               make(chan struct{}),
		publishQueue:       make(chan Event, 65_536),
		publishDone:        make(chan struct{}),
		handle:             handle,
		desiredPresence:    map[string]Event{},
		desiredConnections: map[string]string{},
		desiredCDCSubs:     map[string]string{},
		desiredCDCStatus:   map[string]bool{},
		rateLeases:         map[string]rateLease{},
		seenEvents:         map[string]int64{},
	}
	if err = b.migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	if err = b.heartbeat(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("register cluster node: %w", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	b.cancel = cancel
	go b.runPublisher(runCtx)
	ready := make(chan error, 1)
	go b.run(runCtx, ready)
	select {
	case err = <-ready:
		if err != nil {
			cancel()
			<-b.done
			<-b.publishDone
			pool.Close()
			return nil, err
		}
	case <-ctx.Done():
		cancel()
		<-b.done
		<-b.publishDone
		pool.Close()
		return nil, ctx.Err()
	case <-time.After(5 * time.Second):
		cancel()
		<-b.done
		<-b.publishDone
		pool.Close()
		return nil, fmt.Errorf("cluster listener startup timed out")
	}
	if err = b.loadActivePresence(ctx); err != nil {
		b.Close()
		return nil, fmt.Errorf("load cluster presence: %w", err)
	}
	return b, nil
}

func (b *Bus) NodeID() string { return b.nodeID }

func (b *Bus) Nodes(ctx context.Context) ([]NodeStatus, error) {
	rows, err := b.pool.Query(ctx, fmt.Sprintf(`SELECT node_id,region,last_seen_at FROM %s WHERE last_seen_at >= now()-$1::interval ORDER BY node_id`, b.nodesTable), b.nodeTimeout.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	nodes := []NodeStatus{}
	for rows.Next() {
		var node NodeStatus
		if err := rows.Scan(&node.ID, &node.Region, &node.LastSeen); err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}
	return nodes, rows.Err()
}

func (b *Bus) Publish(ctx context.Context, e Event) error {
	if e.Kind == "presence_track" || e.Kind == "presence_untrack" {
		return b.publishPresence(ctx, e)
	}
	e.ID, e.Source = uuid.NewString(), b.nodeID
	if e.Kind == "broadcast" || e.Kind == "user_broadcast" || e.Kind == "raw" {
		select {
		case b.publishQueue <- e:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
			return fmt.Errorf("cluster publish queue is full")
		}
	}
	return b.insertEvent(ctx, e)
}

func (b *Bus) Close() {
	if b.cancel != nil {
		b.cancel()
		<-b.done
		<-b.publishDone
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE source=$1`, b.presenceTable), b.nodeID)
	_, _ = b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE source=$1`, b.connectionsTable), b.nodeID)
	_, _ = b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE source=$1`, b.cdcSubsTable), b.nodeID)
	_, _ = b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE source=$1`, b.cdcStatusTable), b.nodeID)
	_, _ = b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE node_id=$1`, b.nodesTable), b.nodeID)
	b.pool.Close()
}

func (b *Bus) migrate(ctx context.Context) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Every Realtime node starts with the same schema. PostgreSQL's IF NOT
	// EXISTS checks are not sufficient when concurrent ALTER/CREATE statements
	// race in the system catalog, so serialize this short migration transaction.
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 700))`, b.eventsTable); err != nil {
		return err
	}
	statements := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id uuid PRIMARY KEY, source text NOT NULL, kind text NOT NULL,
			tenant_id text NOT NULL, channel text NOT NULL DEFAULT '', private boolean NOT NULL DEFAULT false,
			sender_id text NOT NULL DEFAULT '', event text NOT NULL DEFAULT '', encoding smallint NOT NULL DEFAULT 0,
			payload jsonb, metadata bytea, binary_payload bytea,
			created_at timestamptz NOT NULL DEFAULT now())`, b.eventsTable),
		fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS seq bigserial`, b.eventsTable),
		fmt.Sprintf(`CREATE UNIQUE INDEX IF NOT EXISTS go_cluster_events_seq_idx ON %s(seq)`, b.eventsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_events_created_idx ON %s(created_at)`, b.eventsTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			node_id text PRIMARY KEY, region text NOT NULL DEFAULT 'unknown', last_seen_at timestamptz NOT NULL)`, b.nodesTable),
		fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS region text NOT NULL DEFAULT 'unknown'`, b.nodesTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_nodes_seen_idx ON %s(last_seen_at)`, b.nodesTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			sender_id text PRIMARY KEY, source text NOT NULL, tenant_id text NOT NULL,
			channel text NOT NULL, private boolean NOT NULL, presence_key text NOT NULL,
			presence_ref text NOT NULL, payload jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())`, b.presenceTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_presence_topic_idx ON %s(tenant_id,private,channel)`, b.presenceTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_presence_source_idx ON %s(source)`, b.presenceTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			client_id text PRIMARY KEY, source text NOT NULL, tenant_id text NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now())`, b.connectionsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_connections_tenant_idx ON %s(tenant_id)`, b.connectionsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_connections_source_idx ON %s(source)`, b.connectionsTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			tenant_id text NOT NULL, kind text NOT NULL, bucket bigint NOT NULL,
			count bigint NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY(tenant_id,kind,bucket))`, b.rateLimitsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_rate_limits_updated_idx ON %s(updated_at)`, b.rateLimitsTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			subscription_id text PRIMARY KEY, source text NOT NULL, tenant_id text NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now())`, b.cdcSubsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_cdc_subscriptions_tenant_idx ON %s(tenant_id)`, b.cdcSubsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_cdc_subscriptions_source_idx ON %s(source)`, b.cdcSubsTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			tenant_id text NOT NULL, source text NOT NULL, connected boolean NOT NULL,
			updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(tenant_id,source))`, b.cdcStatusTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS go_cluster_cdc_status_source_idx ON %s(source)`, b.cdcStatusTable),
	}
	for _, statement := range statements {
		if _, err = tx.Exec(ctx, statement); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (b *Bus) run(ctx context.Context, ready chan<- error) {
	defer close(b.done)
	first := true
	retryDelay := 250 * time.Millisecond
	if err := b.pool.QueryRow(ctx, fmt.Sprintf(`SELECT COALESCE(max(seq),0) FROM %s`, b.eventsTable)).Scan(&b.eventCursor); err != nil {
		ready <- fmt.Errorf("initialize cluster event cursor: %w", err)
		return
	}
	b.eventFloor = b.eventCursor
	for ctx.Err() == nil {
		acquireTimeout := b.nodeTimeout
		if acquireTimeout < 2*time.Second {
			acquireTimeout = 2 * time.Second
		}
		acquireCtx, acquireCancel := context.WithTimeout(ctx, acquireTimeout)
		conn, err := b.pool.Acquire(acquireCtx)
		acquireCancel()
		if err != nil {
			if first {
				ready <- fmt.Errorf("acquire cluster listener: %w", err)
				return
			}
			slog.Warn("cluster listener acquire failed; retrying", "retry", retryDelay, "error", err)
			if !wait(ctx, retryDelay) {
				return
			}
			if retryDelay < 5*time.Second {
				retryDelay *= 2
			}
			continue
		}
		_, err = conn.Exec(ctx, "LISTEN "+pgx.Identifier{b.notifyChannel}.Sanitize())
		if err != nil {
			conn.Release()
			if first {
				ready <- fmt.Errorf("listen for cluster events: %w", err)
				return
			}
			slog.Warn("cluster listener setup failed; retrying", "retry", retryDelay, "error", err)
			if !wait(ctx, retryDelay) {
				return
			}
			if retryDelay < 5*time.Second {
				retryDelay *= 2
			}
			continue
		}
		initialListen := first
		if !initialListen {
			// Re-register the node before processing new notifications. This also
			// restores desired presence and cleans stale peer state after a database
			// interruption instead of waiting for the next periodic heartbeat.
			b.maintain(ctx)
		}
		replayAfter := b.eventCursor
		if !initialListen && replayAfter > clusterReplayWindow {
			replayAfter -= clusterReplayWindow
		}
		if replayAfter < b.eventFloor {
			replayAfter = b.eventFloor
		}
		if err = b.replayPersisted(ctx, replayAfter); err != nil {
			conn.Release()
			if initialListen {
				ready <- fmt.Errorf("replay cluster events: %w", err)
				return
			}
			slog.Warn("cluster event replay failed; retrying", "error", err)
			if !wait(ctx, retryDelay) {
				return
			}
			continue
		}
		if first {
			ready <- nil
			first = false
		}
		retryDelay = 250 * time.Millisecond
		nextMaintenance := time.Now().Add(b.heartbeatInterval)
		nextReplay := time.Now().Add(clusterLiveReplayInterval)
		for ctx.Err() == nil {
			remaining := time.Until(nextMaintenance)
			if remaining <= 0 {
				b.maintain(ctx)
				if !time.Now().Before(nextReplay) {
					b.replayRecent(ctx)
					nextReplay = time.Now().Add(clusterLiveReplayInterval)
				}
				nextMaintenance = time.Now().Add(b.heartbeatInterval)
				continue
			}
			waitCtx, cancel := context.WithTimeout(ctx, remaining)
			n, waitErr := conn.Conn().WaitForNotification(waitCtx)
			cancel()
			if waitErr == nil {
				if receiveErr := b.receive(ctx, n.Payload); receiveErr != nil {
					slog.Warn("cluster event delivery failed; reconnecting", "error", receiveErr)
					break
				}
				continue
			}
			if errors.Is(waitErr, context.DeadlineExceeded) {
				b.maintain(ctx)
				if !time.Now().Before(nextReplay) {
					b.replayRecent(ctx)
					nextReplay = time.Now().Add(clusterLiveReplayInterval)
				}
				nextMaintenance = time.Now().Add(b.heartbeatInterval)
				continue
			}
			break
		}
		conn.Release()
		if ctx.Err() == nil {
			slog.Warn("cluster listener disconnected; reconnecting")
		}
		if ctx.Err() == nil && !wait(ctx, 250*time.Millisecond) {
			return
		}
	}
}

func (b *Bus) receive(ctx context.Context, id string) error {
	var e Event
	var err error
	if strings.HasPrefix(id, "{") {
		err = json.Unmarshal([]byte(id), &e)
	} else {
		e, err = b.get(ctx, id)
	}
	if err != nil {
		slog.Warn("cluster event lookup failed", "error", err)
		return err
	}
	if e.Seq > 0 {
		return b.deliverPersisted(e)
	}
	if e.Source != b.nodeID && b.handle != nil {
		return b.handle(e)
	}
	return nil
}

const (
	clusterReplayWindow       int64 = 65_536
	clusterLiveReplayOverlap  int64 = 1_024
	clusterLiveReplayInterval       = time.Second
)

// replayRecent supplements LISTEN with a small periodic durable scan. LISTEN
// notifications can fall into the deadline/cancellation boundary used for
// heartbeat maintenance without the PostgreSQL connection fully disconnecting;
// reconnect-only replay cannot close that gap. The overlap also covers normal
// sequence-allocation/commit reordering and deliverPersisted de-duplicates it.
func (b *Bus) replayRecent(parent context.Context) {
	after := b.eventCursor - clusterLiveReplayOverlap
	if after < b.eventFloor {
		after = b.eventFloor
	}
	timeout := b.heartbeatInterval
	if timeout < 2*time.Second {
		timeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	if err := b.replayPersisted(ctx, after); err != nil && parent.Err() == nil {
		slog.Warn("cluster periodic event replay failed", "error", err)
	}
}

// replayPersisted closes the reliability gap inherent in PostgreSQL LISTEN:
// notifications are transient, while cluster events are retained for an hour.
// A bounded overlap covers sequence allocation/commit reordering and the seen
// set prevents the overlap or queued notifications from duplicating delivery.
func (b *Bus) replayPersisted(ctx context.Context, after int64) error {
	started := time.Now()
	total := 0
	for {
		rows, err := b.pool.Query(ctx, fmt.Sprintf(`SELECT seq,id::text,source,kind,tenant_id,channel,private,sender_id,event,encoding,
			COALESCE(payload,'null'::jsonb),COALESCE(metadata,''::bytea),COALESCE(binary_payload,''::bytea)
			FROM %s WHERE seq>$1 ORDER BY seq LIMIT 1000`, b.eventsTable), after)
		if err != nil {
			return err
		}
		count := 0
		for rows.Next() {
			var event Event
			var encoding int16
			if err = rows.Scan(&event.Seq, &event.ID, &event.Source, &event.Kind, &event.TenantID, &event.Channel, &event.Private,
				&event.SenderID, &event.Event, &encoding, &event.Payload, &event.Metadata, &event.Binary); err != nil {
				rows.Close()
				return err
			}
			event.Encoding = byte(encoding)
			count++
			if err = b.deliverPersisted(event); err != nil {
				rows.Close()
				return err
			}
			after = event.Seq
			if count%100 == 0 {
				slog.Debug("cluster event replay progress", "batch_events", count, "total", total+count, "through", after, "elapsed", time.Since(started))
			}
		}
		if err = rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		total += count
		if count > 0 {
			slog.Debug("cluster event replay batch", "events", count, "total", total, "through", after, "elapsed", time.Since(started))
		}
		if count < 1000 {
			if total > 0 {
				slog.Debug("cluster event replay complete", "events", total, "elapsed", time.Since(started))
			}
			return nil
		}
	}
}

func (b *Bus) deliverPersisted(event Event) error {
	if _, duplicate := b.seenEvents[event.ID]; duplicate {
		return nil
	}
	if event.Source != b.nodeID && b.handle != nil {
		if err := b.handle(event); err != nil {
			return err
		}
	}
	b.seenEvents[event.ID] = event.Seq
	if event.Seq > b.eventCursor {
		b.eventCursor = event.Seq
	}
	if len(b.seenEvents) > int(2*clusterReplayWindow) {
		cutoff := b.eventCursor - clusterReplayWindow
		for id, seq := range b.seenEvents {
			if seq < cutoff {
				delete(b.seenEvents, id)
			}
		}
	}
	return nil
}

func (b *Bus) runPublisher(ctx context.Context) {
	defer close(b.publishDone)
	for {
		select {
		case <-ctx.Done():
			return
		case first := <-b.publishQueue:
			batch := []Event{first}
			timer := time.NewTimer(time.Millisecond)
		collect:
			for len(batch) < 256 {
				select {
				case event := <-b.publishQueue:
					batch = append(batch, event)
				case <-timer.C:
					break collect
				case <-ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return
				}
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			if err := b.publishBatch(ctx, batch); err != nil && ctx.Err() == nil {
				slog.Warn("cluster broadcast batch failed", "events", len(batch), "error", err)
			}
		}
	}
}

func (b *Bus) publishBatch(ctx context.Context, events []Event) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	batch := &pgx.Batch{}
	insertSQL := fmt.Sprintf(`WITH inserted AS (
		INSERT INTO %s(id,source,kind,tenant_id,channel,private,sender_id,event,encoding,payload,metadata,binary_payload)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING id)
		SELECT pg_notify($13,id::text) FROM inserted`, b.eventsTable)
	for _, event := range events {
		raw, marshalErr := json.Marshal(event)
		if marshalErr == nil && len(raw) <= 7900 {
			batch.Queue(`SELECT pg_notify($1,$2)`, b.notifyChannel, string(raw))
			continue
		}
		var payload any
		if len(event.Payload) > 0 {
			payload = event.Payload
		}
		batch.Queue(insertSQL, event.ID, event.Source, event.Kind, event.TenantID, event.Channel, event.Private, event.SenderID, event.Event, int16(event.Encoding), payload, event.Metadata, event.Binary, b.notifyChannel)
	}
	results := tx.SendBatch(ctx, batch)
	for range events {
		if _, err = results.Exec(); err != nil {
			_ = results.Close()
			return err
		}
	}
	if err = results.Close(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (b *Bus) maintain(parent context.Context) {
	timeout := b.heartbeatInterval
	if timeout < 2*time.Second {
		timeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	if err := b.heartbeat(ctx); err != nil {
		slog.Warn("cluster heartbeat failed", "error", err)
		return
	}
	if err := b.syncOwnedState(ctx); err != nil {
		slog.Warn("cluster owned state sync failed", "error", err)
	}
	if err := b.syncOwnedPresence(ctx); err != nil {
		slog.Warn("cluster presence sync failed", "error", err)
	}
	if err := b.reapStaleNodes(ctx); err != nil {
		slog.Warn("cluster stale-node cleanup failed", "error", err)
	}
	_, _ = b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE created_at < now()-interval '1 hour'`, b.eventsTable))
	_, _ = b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE updated_at < now()-interval '1 hour'`, b.rateLimitsTable))
}

// syncOwnedState restores durable coordination rows that a peer may have
// removed while this process was alive but temporarily missed heartbeats. The
// in-process maps are the desired state; holding desiredMu through the short
// transaction prevents a concurrent close/unsubscribe from being resurrected.
func (b *Bus) syncOwnedState(ctx context.Context) error {
	b.desiredMu.Lock()
	defer b.desiredMu.Unlock()

	connectionIDs := make([]string, 0, len(b.desiredConnections))
	connectionTenants := make([]string, 0, len(b.desiredConnections))
	for clientID, tenantID := range b.desiredConnections {
		connectionIDs = append(connectionIDs, clientID)
		connectionTenants = append(connectionTenants, tenantID)
	}
	subscriptionIDs := make([]string, 0, len(b.desiredCDCSubs))
	subscriptionTenants := make([]string, 0, len(b.desiredCDCSubs))
	for subscriptionID, tenantID := range b.desiredCDCSubs {
		subscriptionIDs = append(subscriptionIDs, subscriptionID)
		subscriptionTenants = append(subscriptionTenants, tenantID)
	}
	statusTenants := make([]string, 0, len(b.desiredCDCStatus))
	for tenantID, connected := range b.desiredCDCStatus {
		if connected {
			statusTenants = append(statusTenants, tenantID)
		}
	}

	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	statements := []struct {
		query string
		args  []any
	}{
		{fmt.Sprintf(`DELETE FROM %s WHERE source=$1 AND NOT (client_id=ANY($2::text[]))`, b.connectionsTable), []any{b.nodeID, connectionIDs}},
		{fmt.Sprintf(`INSERT INTO %s(client_id,source,tenant_id)
			SELECT value,$1,tenant FROM unnest($2::text[],$3::text[]) AS desired(value,tenant)
			ON CONFLICT(client_id) DO UPDATE SET source=excluded.source,tenant_id=excluded.tenant_id`, b.connectionsTable), []any{b.nodeID, connectionIDs, connectionTenants}},
		{fmt.Sprintf(`DELETE FROM %s WHERE source=$1 AND NOT (subscription_id=ANY($2::text[]))`, b.cdcSubsTable), []any{b.nodeID, subscriptionIDs}},
		{fmt.Sprintf(`INSERT INTO %s(subscription_id,source,tenant_id)
			SELECT value,$1,tenant FROM unnest($2::text[],$3::text[]) AS desired(value,tenant)
			ON CONFLICT(subscription_id) DO UPDATE SET source=excluded.source,tenant_id=excluded.tenant_id`, b.cdcSubsTable), []any{b.nodeID, subscriptionIDs, subscriptionTenants}},
		{fmt.Sprintf(`DELETE FROM %s WHERE source=$1 AND NOT (tenant_id=ANY($2::text[]))`, b.cdcStatusTable), []any{b.nodeID, statusTenants}},
		{fmt.Sprintf(`INSERT INTO %s(tenant_id,source,connected,updated_at)
			SELECT tenant,$1,true,now() FROM unnest($2::text[]) AS desired(tenant)
			ON CONFLICT(tenant_id,source) DO UPDATE SET connected=true,updated_at=now()`, b.cdcStatusTable), []any{b.nodeID, statusTenants}},
	}
	for _, statement := range statements {
		if _, err = tx.Exec(ctx, statement.query, statement.args...); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (b *Bus) heartbeat(ctx context.Context) error {
	_, err := b.pool.Exec(ctx, fmt.Sprintf(`INSERT INTO %s(node_id,region,last_seen_at) VALUES($1,$2,now())
		ON CONFLICT(node_id) DO UPDATE SET region=excluded.region,last_seen_at=excluded.last_seen_at`, b.nodesTable), b.nodeID, b.region)
	return err
}

type presenceBody struct {
	Key     string         `json:"key"`
	Ref     string         `json:"ref"`
	Payload map[string]any `json:"payload"`
}

func (b *Bus) publishPresence(ctx context.Context, e Event) error {
	e.ID, e.Source = uuid.NewString(), b.nodeID
	if !strings.Contains(e.SenderID, ":") {
		e.SenderID = b.nodeID + ":" + e.SenderID
	}
	b.desiredMu.Lock()
	defer b.desiredMu.Unlock()
	if e.Kind == "presence_track" {
		var body presenceBody
		if err := json.Unmarshal(e.Payload, &body); err != nil || body.Key == "" || body.Ref == "" || body.Payload == nil {
			return fmt.Errorf("invalid presence track payload")
		}
		b.desiredPresence[e.SenderID] = cloneEvent(e)
	} else {
		delete(b.desiredPresence, e.SenderID)
	}
	return b.persistPresenceEvent(ctx, e)
}

func (b *Bus) persistPresenceEvent(ctx context.Context, e Event) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if e.Kind == "presence_track" {
		var body presenceBody
		if err = json.Unmarshal(e.Payload, &body); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s(sender_id,source,tenant_id,channel,private,presence_key,presence_ref,payload,updated_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,now()) ON CONFLICT(sender_id) DO UPDATE SET
			source=excluded.source,tenant_id=excluded.tenant_id,channel=excluded.channel,private=excluded.private,
			presence_key=excluded.presence_key,presence_ref=excluded.presence_ref,payload=excluded.payload,updated_at=now()`, b.presenceTable),
			e.SenderID, e.Source, e.TenantID, e.Channel, e.Private, body.Key, body.Ref, body.Payload)
	} else {
		_, err = tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE sender_id=$1 AND source=$2`, b.presenceTable), e.SenderID, b.nodeID)
	}
	if err != nil {
		return err
	}
	if err = b.insertEventWith(ctx, tx, e); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (b *Bus) syncOwnedPresence(ctx context.Context) error {
	b.desiredMu.Lock()
	defer b.desiredMu.Unlock()
	rows, err := b.pool.Query(ctx, fmt.Sprintf(`SELECT sender_id,tenant_id,channel,private,presence_key,presence_ref,payload FROM %s WHERE source=$1`, b.presenceTable), b.nodeID)
	if err != nil {
		return err
	}
	existing := map[string]Event{}
	for rows.Next() {
		var event Event
		var body presenceBody
		if err = rows.Scan(&event.SenderID, &event.TenantID, &event.Channel, &event.Private, &body.Key, &body.Ref, &body.Payload); err != nil {
			rows.Close()
			return err
		}
		event.Kind = "presence_track"
		event.Payload, _ = json.Marshal(body)
		existing[event.SenderID] = event
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for id, event := range b.desiredPresence {
		if current, ok := existing[id]; ok && samePresence(current, event) {
			continue
		}
		event.ID, event.Source = uuid.NewString(), b.nodeID
		if err = b.persistPresenceEvent(ctx, event); err != nil {
			return err
		}
	}
	for id := range existing {
		if _, ok := b.desiredPresence[id]; ok {
			continue
		}
		event := Event{ID: uuid.NewString(), Source: b.nodeID, Kind: "presence_untrack", SenderID: id}
		if err = b.persistPresenceEvent(ctx, event); err != nil {
			return err
		}
	}
	return nil
}

func (b *Bus) loadActivePresence(ctx context.Context) error {
	cutoff := time.Now().Add(-b.nodeTimeout)
	rows, err := b.pool.Query(ctx, fmt.Sprintf(`SELECT p.source,p.sender_id,p.tenant_id,p.channel,p.private,p.presence_key,p.presence_ref,p.payload
		FROM %s p JOIN %s n ON n.node_id=p.source WHERE p.source<>$1 AND n.last_seen_at >= $2`, b.presenceTable, b.nodesTable), b.nodeID, cutoff)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var e Event
		var body presenceBody
		if err = rows.Scan(&e.Source, &e.SenderID, &e.TenantID, &e.Channel, &e.Private, &body.Key, &body.Ref, &body.Payload); err != nil {
			return err
		}
		e.Kind = "presence_track"
		e.Payload, _ = json.Marshal(body)
		if b.handle != nil {
			b.handle(e)
		}
	}
	return rows.Err()
}

func (b *Bus) reapStaleNodes(ctx context.Context) error {
	cutoff := time.Now().Add(-b.nodeTimeout)
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, fmt.Sprintf(`WITH stale AS (
		DELETE FROM %s WHERE node_id<>$1 AND last_seen_at<$2 RETURNING node_id)
		, removed_connections AS (
		DELETE FROM %s c USING stale s WHERE c.source=s.node_id)
		, removed_cdc_subscriptions AS (
		DELETE FROM %s c USING stale s WHERE c.source=s.node_id)
		, removed_cdc_status AS (
		DELETE FROM %s c USING stale s WHERE c.source=s.node_id)
		DELETE FROM %s p USING stale s WHERE p.source=s.node_id
		RETURNING p.sender_id,p.tenant_id,p.channel,p.private`, b.nodesTable, b.connectionsTable, b.cdcSubsTable, b.cdcStatusTable, b.presenceTable), b.nodeID, cutoff)
	if err != nil {
		return err
	}
	var removed []Event
	for rows.Next() {
		e := Event{ID: uuid.NewString(), Source: b.nodeID, Kind: "presence_untrack"}
		if err = rows.Scan(&e.SenderID, &e.TenantID, &e.Channel, &e.Private); err != nil {
			rows.Close()
			return err
		}
		removed = append(removed, e)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, event := range removed {
		if err = b.insertEventWith(ctx, tx, event); err != nil {
			return err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	for _, event := range removed {
		if b.handle != nil {
			b.handle(event)
		}
	}
	return nil
}

// ReserveConnection atomically applies a tenant-wide connection limit across
// all live Go Realtime nodes. The advisory lock, live count, and insert run in
// one statement so reconnect storms do not pay four database round trips per
// socket. Stale reservations are ignored here and removed by maintenance.
func (b *Bus) ReserveConnection(ctx context.Context, tenantID, clientID string, limit int) (bool, error) {
	cutoff := time.Now().Add(-b.nodeTimeout)
	var allowed bool
	err := b.pool.QueryRow(ctx, fmt.Sprintf(`WITH locked AS MATERIALIZED (
		SELECT pg_advisory_xact_lock(hashtextextended($1, 701))
	), live AS MATERIALIZED (
		SELECT count(*)::int AS count FROM %s c
		JOIN %s n ON n.node_id=c.source CROSS JOIN locked
		WHERE c.tenant_id=$1 AND n.last_seen_at >= $4
	), inserted AS (
		INSERT INTO %s(client_id,source,tenant_id)
		SELECT $2,$3,$1 FROM live WHERE $5 <= 0 OR live.count < $5
		ON CONFLICT(client_id) DO UPDATE SET source=excluded.source,tenant_id=excluded.tenant_id,created_at=now()
		RETURNING 1
	)
	SELECT EXISTS(SELECT 1 FROM inserted)`, b.connectionsTable, b.nodesTable, b.connectionsTable),
		tenantID, clientID, b.nodeID, cutoff, limit).Scan(&allowed)
	if err == nil && allowed {
		b.desiredMu.Lock()
		b.desiredConnections[clientID] = tenantID
		b.desiredMu.Unlock()
	}
	return allowed, err
}

func (b *Bus) ReleaseConnection(ctx context.Context, clientID string) error {
	b.desiredMu.Lock()
	delete(b.desiredConnections, clientID)
	b.desiredMu.Unlock()
	_, err := b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE client_id=$1 AND source=$2`, b.connectionsTable), clientID, b.nodeID)
	return err
}

// ConnectionCounts returns live cluster reservations grouped by tenant.
func (b *Bus) ConnectionCounts(ctx context.Context) (map[string]int, error) {
	cutoff := time.Now().Add(-b.nodeTimeout)
	rows, err := b.pool.Query(ctx, fmt.Sprintf(`SELECT c.tenant_id,count(*)::int
		FROM %s c JOIN %s n ON n.node_id=c.source
		WHERE n.last_seen_at >= $1 GROUP BY c.tenant_id`, b.connectionsTable, b.nodesTable), cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var tenantID string
		var count int
		if err = rows.Scan(&tenantID, &count); err != nil {
			return nil, err
		}
		counts[tenantID] = count
	}
	return counts, rows.Err()
}

// SetCDCStatus publishes this node's actual pgoutput connection state. Rows
// are tied to cluster membership, so a crashed node stops contributing after
// the normal node timeout and stale-node reap.
func (b *Bus) SetCDCStatus(ctx context.Context, tenantID string, connected bool) error {
	b.desiredMu.Lock()
	if connected {
		b.desiredCDCStatus[tenantID] = true
	} else {
		delete(b.desiredCDCStatus, tenantID)
	}
	b.desiredMu.Unlock()
	if !connected {
		_, err := b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE tenant_id=$1 AND source=$2`, b.cdcStatusTable), tenantID, b.nodeID)
		return err
	}
	_, err := b.pool.Exec(ctx, fmt.Sprintf(`INSERT INTO %s(tenant_id,source,connected,updated_at)
		VALUES($1,$2,true,now()) ON CONFLICT(tenant_id,source) DO UPDATE SET connected=true,updated_at=now()`, b.cdcStatusTable), tenantID, b.nodeID)
	return err
}

func (b *Bus) CDCConnected(ctx context.Context, tenantID string) (bool, error) {
	cutoff := time.Now().Add(-b.nodeTimeout)
	var connected bool
	err := b.pool.QueryRow(ctx, fmt.Sprintf(`SELECT EXISTS(
		SELECT 1 FROM %s c JOIN %s n ON n.node_id=c.source
		WHERE c.tenant_id=$1 AND c.connected AND n.last_seen_at >= $2)`, b.cdcStatusTable, b.nodesTable), tenantID, cutoff).Scan(&connected)
	return connected, err
}

// AllowRate increments a fixed wall-clock bucket only when the cluster-wide
// limit would not be exceeded.
func (b *Bus) AllowRate(ctx context.Context, tenantID, kind string, limit, amount int, period time.Duration) (bool, error) {
	if limit <= 0 {
		return true, nil
	}
	if amount < 1 || period <= 0 {
		return false, fmt.Errorf("invalid cluster rate-limit request")
	}
	bucket := time.Now().UnixNano() / period.Nanoseconds()
	key := tenantID + "\x00" + kind
	b.rateMu.Lock()
	lease := b.rateLeases[key]
	if lease.bucket == bucket && lease.remaining >= amount {
		lease.remaining -= amount
		b.rateLeases[key] = lease
		b.rateMu.Unlock()
		return true, nil
	}
	reserve := limit / 100
	if reserve < amount {
		reserve = amount
	}
	if reserve > 256 && amount <= 256 {
		reserve = 256
	}
	var count int64
	err := b.pool.QueryRow(ctx, fmt.Sprintf(`INSERT INTO %s(tenant_id,kind,bucket,count,updated_at)
		VALUES($1,$2,$3,$4,now())
		ON CONFLICT(tenant_id,kind,bucket) DO UPDATE SET count=%s.count+excluded.count,updated_at=now()
		WHERE %s.count+excluded.count <= $5
		RETURNING count`, b.rateLimitsTable, b.rateLimitsTable, b.rateLimitsTable), tenantID, kind, bucket, reserve, limit).Scan(&count)
	if errors.Is(err, pgx.ErrNoRows) {
		b.rateMu.Unlock()
		return false, nil
	}
	if err != nil {
		b.rateMu.Unlock()
		return false, err
	}
	b.rateLeases[key] = rateLease{bucket: bucket, remaining: reserve - amount}
	b.rateMu.Unlock()
	return count <= int64(limit), nil
}

// ResetRate clears persisted buckets and cached leases after a tenant rate
// setting changes, then asks peer Go nodes to discard their local state too.
func (b *Bus) ResetRate(ctx context.Context, tenantID string, kinds ...string) error {
	if tenantID == "" || len(kinds) == 0 {
		return nil
	}
	b.ClearRateLeases(tenantID, kinds...)
	if _, err := b.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE tenant_id=$1 AND kind=ANY($2)`, b.rateLimitsTable), tenantID, kinds); err != nil {
		return err
	}
	payload, err := json.Marshal(kinds)
	if err != nil {
		return err
	}
	return b.Publish(ctx, Event{Kind: "rate_reset", TenantID: tenantID, Payload: payload})
}

func (b *Bus) ClearRateLeases(tenantID string, kinds ...string) {
	b.rateMu.Lock()
	defer b.rateMu.Unlock()
	for _, kind := range kinds {
		delete(b.rateLeases, tenantID+"\x00"+kind)
	}
}

// RegisterCDCSubscription returns the number of live subscriptions that
// existed before this one. A zero result tells the new consumer to advance an
// idle durable slot so it cannot replay changes from a period with no clients.
func (b *Bus) RegisterCDCSubscription(ctx context.Context, tenantID, subscriptionID string) (int, error) {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 914))`, tenantID); err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-b.nodeTimeout)
	if _, err = tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s c WHERE NOT EXISTS (
		SELECT 1 FROM %s n WHERE n.node_id=c.source AND n.last_seen_at >= $1)`, b.cdcSubsTable, b.nodesTable), cutoff); err != nil {
		return 0, err
	}
	var previous int
	if err = tx.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE tenant_id=$1`, b.cdcSubsTable), tenantID).Scan(&previous); err != nil {
		return 0, err
	}
	if _, err = tx.Exec(ctx, fmt.Sprintf(`INSERT INTO %s(subscription_id,source,tenant_id) VALUES($1,$2,$3)
		ON CONFLICT(subscription_id) DO UPDATE SET source=excluded.source,tenant_id=excluded.tenant_id,created_at=now()`, b.cdcSubsTable), subscriptionID, b.nodeID, tenantID); err != nil {
		return 0, err
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	b.desiredMu.Lock()
	b.desiredCDCSubs[subscriptionID] = tenantID
	b.desiredMu.Unlock()
	return previous, nil
}

// UnregisterCDCSubscription removes this node's subscription and returns the
// number of live subscriptions left for the tenant. The per-tenant advisory
// lock serializes this result with RegisterCDCSubscription so callers can
// safely decide whether an idle durable slot needs maintenance.
func (b *Bus) UnregisterCDCSubscription(ctx context.Context, tenantID, subscriptionID string) (int, error) {
	b.desiredMu.Lock()
	delete(b.desiredCDCSubs, subscriptionID)
	b.desiredMu.Unlock()
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 914))`, tenantID); err != nil {
		return 0, err
	}
	if _, err = tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE subscription_id=$1 AND source=$2`, b.cdcSubsTable), subscriptionID, b.nodeID); err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-b.nodeTimeout)
	if _, err = tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s c WHERE NOT EXISTS (
		SELECT 1 FROM %s n WHERE n.node_id=c.source AND n.last_seen_at >= $1)`, b.cdcSubsTable, b.nodesTable), cutoff); err != nil {
		return 0, err
	}
	var remaining int
	if err = tx.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE tenant_id=$1`, b.cdcSubsTable), tenantID).Scan(&remaining); err != nil {
		return 0, err
	}
	return remaining, tx.Commit(ctx)
}

func (b *Bus) insertEvent(ctx context.Context, e Event) error {
	return b.insertEventWith(ctx, b.pool, e)
}

type execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func (b *Bus) insertEventWith(ctx context.Context, db execer, e Event) error {
	var payload any
	if len(e.Payload) > 0 {
		payload = e.Payload
	}
	_, err := db.Exec(ctx, fmt.Sprintf(`WITH inserted AS (
		INSERT INTO %s(id,source,kind,tenant_id,channel,private,sender_id,event,encoding,payload,metadata,binary_payload)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING id)
		SELECT pg_notify($13,id::text) FROM inserted`, b.eventsTable),
		e.ID, e.Source, e.Kind, e.TenantID, e.Channel, e.Private, e.SenderID, e.Event, int16(e.Encoding), payload, e.Metadata, e.Binary, b.notifyChannel)
	return err
}

func (b *Bus) get(ctx context.Context, id string) (Event, error) {
	var e Event
	var encoding int16
	err := b.pool.QueryRow(ctx, fmt.Sprintf(`SELECT seq,id::text,source,kind,tenant_id,channel,private,sender_id,event,encoding,
		COALESCE(payload,'null'::jsonb),COALESCE(metadata,''::bytea),COALESCE(binary_payload,''::bytea)
		FROM %s WHERE id=$1`, b.eventsTable), id).Scan(&e.Seq, &e.ID, &e.Source, &e.Kind, &e.TenantID, &e.Channel, &e.Private, &e.SenderID, &e.Event, &encoding, &e.Payload, &e.Metadata, &e.Binary)
	e.Encoding = byte(encoding)
	return e, err
}

func cloneEvent(e Event) Event {
	e.Payload = append(json.RawMessage(nil), e.Payload...)
	e.Metadata = append([]byte(nil), e.Metadata...)
	e.Binary = append([]byte(nil), e.Binary...)
	return e
}

func samePresence(a, b Event) bool {
	if a.TenantID != b.TenantID || a.Channel != b.Channel || a.Private != b.Private {
		return false
	}
	var av, bv any
	return json.Unmarshal(a.Payload, &av) == nil && json.Unmarshal(b.Payload, &bv) == nil && reflect.DeepEqual(av, bv)
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func identifier(v string) bool {
	if v == "" {
		return false
	}
	for i, r := range v {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || i > 0 && r >= '0' && r <= '9') {
			return false
		}
	}
	return !strings.Contains(v, "\x00")
}
