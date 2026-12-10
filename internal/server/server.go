package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/supabase-community/go-realtime/internal/auth"
	"github.com/supabase-community/go-realtime/internal/cdc"
	"github.com/supabase-community/go-realtime/internal/cluster"
	"github.com/supabase-community/go-realtime/internal/config"
	"github.com/supabase-community/go-realtime/internal/hub"
	"github.com/supabase-community/go-realtime/internal/metrics"
	"github.com/supabase-community/go-realtime/internal/protocol"
	"github.com/supabase-community/go-realtime/internal/store"
	"github.com/supabase-community/go-realtime/internal/tenant"
	"github.com/supabase-community/go-realtime/internal/tenantdb"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type Server struct {
	cfg             config.Config
	store           store.Store
	hub             *hub.Hub
	tenantDB        *tenantdb.Manager
	cdc             *cdc.Manager
	cluster         *cluster.Bus
	metric          *metrics.Metrics
	zta             *auth.CloudflareAccess
	limits          *tenantLimits
	clientsMu       sync.RWMutex
	clients         map[string]*client
	reservations    map[string]string
	started         time.Time
	dedupeMu        sync.Mutex
	dedupe          map[string]time.Time
	longPollMu      sync.RWMutex
	longPoll        map[string]*longPollSession
	longPollRPCMu   sync.Mutex
	longPollRPC     map[string]chan longPollResult
	metricsRPCMu    sync.Mutex
	metricsRPC      map[string]chan metricsChunk
	controlRPCMu    sync.Mutex
	controlRPC      map[string]chan controlRPCResponse
	cdcOwnerRPCMu   sync.Mutex
	cdcOwnerRPC     map[string]chan cdcOwnerResponse
	longPollCancel  context.CancelFunc
	longPollDone    chan struct{}
	janitorCancel   context.CancelFunc
	janitorDone     chan struct{}
	metricsCancel   context.CancelFunc
	metricsDone     chan struct{}
	cleanerCancel   context.CancelFunc
	cleanerDone     chan struct{}
	billingCancel   context.CancelFunc
	billingDone     chan struct{}
	placementCancel context.CancelFunc
	placementDone   chan struct{}
	gaugeCancel     context.CancelFunc
	gaugeDone       chan struct{}
	gaugeRefresh    chan struct{}
	migrationMu     sync.Mutex
	migrating       map[string]bool
}

func New(cfg config.Config, st store.Store) (*Server, error) {
	if err := st.Migrate(context.Background()); err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, store: st, hub: hub.New(), tenantDB: tenantdb.NewManager(), cdc: cdc.NewManager(), metric: metrics.New(cfg.Region), limits: newTenantLimits(), clients: map[string]*client{}, reservations: map[string]string{}, started: time.Now(), dedupe: map[string]time.Time{}, longPoll: map[string]*longPollSession{}, longPollRPC: map[string]chan longPollResult{}, metricsRPC: map[string]chan metricsChunk{}, controlRPC: map[string]chan controlRPCResponse{}, cdcOwnerRPC: map[string]chan cdcOwnerResponse{}, longPollDone: make(chan struct{}), migrating: map[string]bool{}}
	s.cdc.SetAdmission(s.admitCDCChange)
	s.cdc.SetStats(func(tenantID string, stats *cdc.StreamStats) {
		if stats == nil {
			s.metric.ClearCDCStream(tenantID)
			return
		}
		s.metric.SetCDCStream(tenantID, stats.Streaming, stats.LagBytes, stats.Behind)
	})
	s.cdc.SetDispatched(func(_ string, _ int, latency time.Duration) { s.metric.ObserveCDCDelivery(latency) })
	s.cdc.SetObserver(func(tenantID string, changes []cdc.Change) {
		for _, change := range changes {
			if isDatabaseBroadcastInsert(change) {
				s.dispatchDatabaseBroadcastForTenant(tenantID, change.New)
			}
		}
	})
	if cfg.DashboardAuth == "zta" {
		s.zta = auth.NewCloudflareAccess(cfg.CloudflareTeamDomain)
	}
	if cfg.ClusterEnabled {
		bus, err := cluster.New(context.Background(), cfg.DatabaseURL, cfg.DBSchema, cfg.Region, cfg.DBIPVersion, cfg.DBAfterConnectQuery, cfg.ClusterHeartbeatInterval, cfg.ClusterNodeTimeout, s.handleClusterEvent)
		if err != nil {
			s.cdc.Close()
			s.tenantDB.Close()
			return nil, fmt.Errorf("cluster bus: %w", err)
		}
		s.cluster = bus
		s.cdc.SetRelay(func(tenantID string, changes []cdc.Change) error {
			raw, err := json.Marshal(changes)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err = bus.Publish(ctx, cluster.Event{Kind: "cdc_changes", TenantID: tenantID, Payload: raw}); err != nil {
				s.metric.RecordCDCStage("relay_persist_error", len(changes))
				return err
			}
			s.metric.RecordCDCStage("relay_persisted", len(changes))
			return nil
		})
		// A separate event kind rather than a marker inside cdc_changes: nodes
		// that predate it ignore an unknown kind, but would fail to authorize an
		// unknown change and stall on it.
		s.cdc.SetResetRelay(func(tenantID, reason string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return bus.Publish(ctx, cluster.Event{Kind: "cdc_stream_reset", TenantID: tenantID, Payload: mustJSON(reason)})
		})
		s.cdc.SetStatus(func(tenantID string, connected bool) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := bus.SetCDCStatus(ctx, tenantID, connected); err != nil {
				slog.Warn("publish cluster CDC status failed", "tenant", tenantID, "connected", connected, "error", err)
			}
		})
	}
	longPollCtx, longPollCancel := context.WithCancel(context.Background())
	s.longPollCancel = longPollCancel
	go s.cleanLongPollSessions(longPollCtx)
	if cfg.RunJanitor {
		janitorCtx, janitorCancel := context.WithCancel(context.Background())
		s.janitorCancel = janitorCancel
		s.janitorDone = make(chan struct{})
		go s.runJanitor(janitorCtx)
	}
	if cfg.MetricsPusherEnabled && cfg.MetricsPusherURL != "" {
		metricsCtx, metricsCancel := context.WithCancel(context.Background())
		s.metricsCancel = metricsCancel
		s.metricsDone = make(chan struct{})
		go s.runMetricsPusher(metricsCtx)
	} else if cfg.MetricsPusherEnabled {
		slog.Warn("metrics pusher not started: METRICS_PUSHER_URL is not configured")
	}
	cleanerCtx, cleanerCancel := context.WithCancel(context.Background())
	s.cleanerCancel = cleanerCancel
	s.cleanerDone = make(chan struct{})
	go s.runMetricsCleaner(cleanerCtx)
	billingCtx, billingCancel := context.WithCancel(context.Background())
	s.billingCancel = billingCancel
	s.billingDone = make(chan struct{})
	go s.runBillingLogger(billingCtx)
	if s.cluster != nil {
		gaugeCtx, gaugeCancel := context.WithCancel(context.Background())
		s.gaugeCancel = gaugeCancel
		s.gaugeDone = make(chan struct{})
		s.gaugeRefresh = make(chan struct{}, 1)
		go s.runClusterGaugeUpdater(gaugeCtx)
		placementCtx, placementCancel := context.WithCancel(context.Background())
		s.placementCancel = placementCancel
		s.placementDone = make(chan struct{})
		go s.runCDCPlacementMonitor(placementCtx)
	}
	return s, nil
}

func (s *Server) Close() {
	if s.gaugeCancel != nil {
		s.gaugeCancel()
		<-s.gaugeDone
	}
	if s.billingCancel != nil {
		s.billingCancel()
		<-s.billingDone
	}
	if s.cleanerCancel != nil {
		s.cleanerCancel()
		<-s.cleanerDone
	}
	if s.metricsCancel != nil {
		s.metricsCancel()
		<-s.metricsDone
	}
	if s.janitorCancel != nil {
		s.janitorCancel()
		<-s.janitorDone
	}
	if s.longPollCancel != nil {
		s.longPollCancel()
		<-s.longPollDone
	}
	if s.placementCancel != nil {
		s.placementCancel()
		<-s.placementDone
	}
	s.clientsMu.RLock()
	clients := make([]*client, 0, len(s.clients))
	for _, c := range s.clients {
		clients = append(clients, c)
	}
	s.clientsMu.RUnlock()
	for _, c := range clients {
		c.close()
	}
	s.cdc.Close()
	if s.cluster != nil {
		s.cluster.Close()
	}
	s.tenantDB.Close()
	s.store.Close()
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthcheck", s.healthcheck)
	mux.HandleFunc("GET /api/ping", s.ping)
	mux.HandleFunc("GET /api/openapi", s.openapi)
	mux.HandleFunc("GET /swaggerui/", s.swaggerUI)
	mux.HandleFunc("GET /api/tenants", s.admin(s.listTenants))
	mux.HandleFunc("POST /api/tenants", s.admin(s.createTenant))
	mux.HandleFunc("GET /api/tenants/{tenant_id}", s.admin(s.getTenant))
	mux.HandleFunc("PUT /api/tenants/{tenant_id}", s.admin(s.updateTenant))
	mux.HandleFunc("PATCH /api/tenants/{tenant_id}", s.admin(s.updateTenant))
	mux.HandleFunc("DELETE /api/tenants/{tenant_id}", s.admin(s.deleteTenant))
	mux.HandleFunc("POST /api/tenants/{tenant_id}/reload", s.admin(s.reloadTenant))
	mux.HandleFunc("POST /api/tenants/{tenant_id}/shutdown", s.admin(s.shutdownTenant))
	mux.HandleFunc("GET /api/tenants/{tenant_id}/health", s.admin(s.tenantHealth))
	mux.HandleFunc("POST /api/broadcast", s.withTenantAuth(s.batchBroadcast))
	mux.HandleFunc("POST /api/broadcast/{topic}/events/{event}", s.withTenantAuth(s.singleBroadcast))
	mux.HandleFunc("GET /socket/websocket", s.websocket)
	mux.HandleFunc("GET /socket/longpoll", s.longPollHandler)
	mux.HandleFunc("POST /socket/longpoll", s.longPollHandler)
	mux.HandleFunc("OPTIONS /socket/longpoll", s.longPollHandler)
	mux.Handle("GET /metrics", s.metricsAuth(http.HandlerFunc(s.serveMetrics)))
	mux.Handle("GET /metrics/{region}", s.metricsAuth(http.HandlerFunc(s.serveMetrics)))
	mux.HandleFunc("GET /", s.homePage)
	mux.HandleFunc("GET /status", s.statusPage)
	mux.HandleFunc("GET /inspector", s.inspectorPage)
	mux.HandleFunc("GET /inspector/new", s.inspectorPage)
	mux.HandleFunc("GET /admin/tenants", s.dashboardAuth(s.dashboardTenants))
	mux.HandleFunc("GET /admin/feature-flags", s.dashboardAuth(s.dashboardFeatureFlags))
	mux.HandleFunc("POST /admin/feature-flags", s.dashboardAuth(s.dashboardFeatureFlags))
	mux.HandleFunc("GET /admin/dashboard", s.dashboardAuth(s.dashboardRedirect))
	mux.HandleFunc("GET /admin/dashboard/sql_inspector", s.dashboardAuth(s.dashboardSQLInspector))
	mux.HandleFunc("POST /admin/dashboard/sql_inspector", s.dashboardAuth(s.dashboardSQLInspector))
	mux.HandleFunc("GET /admin/dashboard/{page}", s.dashboardAuth(s.dashboardDiagnostics))
	return otelhttp.NewHandler(s.instrument(mux), "realtime.http", otelhttp.WithSpanNameFormatter(func(operation string, r *http.Request) string {
		if r.Pattern != "" {
			return r.Pattern
		}
		return operation
	}))
}

func (s *Server) healthcheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("content-type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) ping(w http.ResponseWriter, r *http.Request) {
	if _, err := s.tenantForRequest(r); err != nil {
		writeJSON(w, 401, map[string]any{"message": "Tenant not found in database"})
		return
	}
	writeJSON(w, 200, map[string]any{"message": "Success"})
}

func (s *Server) admin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token := auth.AdminTokenFromRequest(r)
		if _, err := auth.VerifyAdmin(token, s.cfg.APIJWTSecrets, s.cfg.APITokenBlocklist, s.cfg.JWTClaimValidators); err != nil {
			w.WriteHeader(403)
			return
		}
		next(w, r)
	}
}
func (s *Server) metricsAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := auth.AdminTokenFromRequest(r)
		if _, err := auth.VerifyAdmin(token, s.cfg.MetricsJWTSecrets, s.cfg.MetricsTokenBlocklist, s.cfg.JWTClaimValidators); err != nil {
			w.WriteHeader(403)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withTenantAuth(next func(http.ResponseWriter, *http.Request, tenant.Tenant, auth.Claims)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		setCORS(w)
		t, err := s.tenantForRequest(r)
		if err != nil {
			writeJSON(w, 401, map[string]any{"message": "Tenant not found in database"})
			return
		}
		claims, err := auth.VerifyTenant(auth.TokenFromRequest(r), t.JWTSecret, t.JWTJWKS, s.cfg.JWTClaimValidators)
		if err != nil {
			writeJSON(w, 401, map[string]any{"message": "Unauthorized"})
			return
		}
		if t.Suspend {
			writeJSON(w, 403, map[string]any{"message": "Tenant is suspended"})
			return
		}
		next(w, r, t, claims)
	}
}

func setCORS(w http.ResponseWriter) {
	w.Header().Set("access-control-allow-origin", "*")
}

func (s *Server) listTenants(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.List(r.Context())
	if err != nil {
		serverError(w, err)
		return
	}
	data := make([]tenant.Tenant, 0, len(items))
	for _, t := range items {
		data = append(data, t.Public())
	}
	writeJSON(w, 200, map[string]any{"data": data})
}
func (s *Server) getTenant(w http.ResponseWriter, r *http.Request) {
	t, err := s.store.Get(r.Context(), r.PathValue("tenant_id"))
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]any{"message": "not found"})
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"data": t.Public()})
}

func decodeTenant(r *http.Request) (tenant.Upsert, error) {
	var body struct {
		Tenant tenant.Upsert `json:"tenant"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 10<<20))
	if err := dec.Decode(&body); err != nil {
		return tenant.Upsert{}, err
	}
	return body.Tenant, nil
}
func (s *Server) createTenant(w http.ResponseWriter, r *http.Request) {
	in, err := decodeTenant(r)
	if err != nil {
		writeJSON(w, 422, map[string]any{"message": err.Error()})
		return
	}
	if in.ExternalID == "" {
		writeJSON(w, 422, map[string]any{"errors": map[string]any{"external_id": []string{"can't be blank"}}})
		return
	}
	s.upsertTenant(w, r, in.ExternalID, in)
}
func (s *Server) updateTenant(w http.ResponseWriter, r *http.Request) {
	in, err := decodeTenant(r)
	if err != nil {
		writeJSON(w, 422, map[string]any{"message": err.Error()})
		return
	}
	s.upsertTenant(w, r, r.PathValue("tenant_id"), in)
}
func (s *Server) upsertTenant(w http.ResponseWriter, r *http.Request, id string, in tenant.Upsert) {
	result, err := s.upsertControlTenant(r.Context(), id, in)
	if err != nil {
		writeJSON(w, 422, map[string]any{"message": err.Error()})
		return
	}
	t, created := result.Tenant, result.Created
	if _, ok := t.PostgresSettings(); ok {
		migrationsRan, err := s.tenantDB.Migrate(r.Context(), t, s.featureFlagEnabled(r.Context(), t, "use_supabase_realtime_admin"))
		if err != nil {
			if created {
				_ = s.deleteControlTenant(r.Context(), id)
			}
			writeJSON(w, 422, map[string]any{"message": err.Error()})
			return
		}
		if migrationsRan > t.MigrationsRan {
			if err := s.updateControlMigrationsRan(r.Context(), id, migrationsRan); err != nil {
				writeJSON(w, 500, map[string]any{"message": err.Error()})
				return
			}
			t.MigrationsRan = migrationsRan
		}
	}
	if result.HadPrevious {
		eventsChanged := result.Previous.MaxEventsPerSecond != t.MaxEventsPerSecond
		joinsChanged := result.Previous.MaxJoinsPerSecond != t.MaxJoinsPerSecond
		presenceChanged := result.Previous.MaxPresenceEventsPerSecond != t.MaxPresenceEventsPerSecond
		s.limits.reset(id, eventsChanged, joinsChanged, presenceChanged)
		if s.cluster != nil && (eventsChanged || joinsChanged || presenceChanged) {
			kinds := make([]string, 0, 4)
			if eventsChanged {
				kinds = append(kinds, "events", "db_events")
			}
			if joinsChanged {
				kinds = append(kinds, "joins")
			}
			if presenceChanged {
				kinds = append(kinds, "presence")
			}
			resetCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			if err := s.cluster.ResetRate(resetCtx, id, kinds...); err != nil {
				slog.Warn("cluster rate counter reset failed", "tenant", id, "kinds", kinds, "error", err)
			}
			cancel()
		}
	}
	status := 200
	if created {
		status = 201
	}
	w.Header().Set("location", "/api/tenants/"+id)
	writeJSON(w, status, map[string]any{"data": t.Public()})
}

func (s *Server) deleteTenant(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("tenant_id")
	t, err := s.store.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		w.WriteHeader(204)
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	s.disconnectTenant(id, "Server requested disconnect")
	if _, ok := t.PostgresSettings(); ok {
		if err := s.cdc.Teardown(r.Context(), t); err != nil {
			serverError(w, err)
			return
		}
	}
	s.tenantDB.Shutdown(id)
	if err := s.deleteControlTenant(r.Context(), id); err != nil {
		serverError(w, err)
		return
	}
	w.WriteHeader(204)
}
func (s *Server) reloadTenant(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("tenant_id")
	if _, err := s.store.Get(r.Context(), id); errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]any{"message": "not found"})
		return
	}
	s.disconnectTenant(id, "Server requested disconnect")
	s.cdc.StopTenant(id)
	s.tenantDB.Shutdown(id)
	w.WriteHeader(204)
}
func (s *Server) shutdownTenant(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("tenant_id")
	if _, err := s.store.Get(r.Context(), id); errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]any{"message": "not found"})
		return
	}
	s.cdc.StopTenant(id)
	s.tenantDB.Shutdown(id)
	w.WriteHeader(204)
}
func (s *Server) tenantHealth(w http.ResponseWriter, r *http.Request) {
	t, err := s.store.Get(r.Context(), r.PathValue("tenant_id"))
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]any{"message": "not found"})
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	connected := s.tenantConnectionCount(t.ExternalID)
	if s.cluster != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		if counts, countErr := s.cluster.ConnectionCounts(ctx); countErr == nil {
			connected = counts[t.ExternalID]
		}
		cancel()
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	dbConnected := s.tenantDB.Connected(ctx, t.ExternalID)
	cancel()
	replicationConnected := s.cdc.Connected(t.ExternalID)
	if s.cluster != nil {
		ctx, cancel = context.WithTimeout(r.Context(), 2*time.Second)
		if clusterConnected, clusterErr := s.cluster.CDCConnected(ctx, t.ExternalID); clusterErr == nil {
			replicationConnected = clusterConnected
		} else {
			slog.Warn("tenant health cluster CDC lookup failed", "tenant", t.ExternalID, "error", clusterErr)
		}
		cancel()
	}
	// The Go pgoutput stream owns a live tenant-database connection even when
	// no authorization/replay pool is currently cached.
	dbConnected = dbConnected || replicationConnected
	ctx, cancel = context.WithTimeout(r.Context(), 2*time.Second)
	migrationsReady, migrationErr := s.tenantDB.MigrationsReady(ctx, t)
	cancel()
	if migrationErr != nil {
		slog.Warn("tenant health migration inspection failed", "tenant", t.ExternalID, "error", migrationErr)
	}
	healthy := dbConnected || connected == 0 && migrationsReady
	if !migrationsReady {
		s.scheduleTenantMigration(t)
	}
	node := "go-realtime"
	if hostname, hostnameErr := os.Hostname(); hostnameErr == nil && hostname != "" {
		node += "@" + hostname
	}
	if s.cluster != nil {
		node = s.cluster.NodeID()
	}
	writeJSON(w, 200, map[string]any{"data": map[string]any{
		"healthy": healthy, "db_connected": dbConnected, "replication_connected": replicationConnected,
		"connected_cluster": connected, "region": s.cfg.Region, "node": node,
	}})
}

func (s *Server) scheduleTenantMigration(t tenant.Tenant) {
	s.migrationMu.Lock()
	if s.migrating[t.ExternalID] {
		s.migrationMu.Unlock()
		return
	}
	s.migrating[t.ExternalID] = true
	s.migrationMu.Unlock()
	go func() {
		defer func() {
			s.migrationMu.Lock()
			delete(s.migrating, t.ExternalID)
			s.migrationMu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		started := time.Now()
		hostname := "tenant database"
		if settings, ok := t.PostgresSettings(); ok {
			if value := fmt.Sprint(settings["db_host"]); value != "" && value != "<nil>" {
				hostname = value
			}
		}
		slog.Info("Applying migrations to "+hostname, "project", t.ExternalID)
		count, err := s.tenantDB.Migrate(ctx, t, s.featureFlagEnabled(ctx, t, "use_supabase_realtime_admin"))
		if err != nil {
			slog.Error("MigrationsFailedToRun", "project", t.ExternalID, "error", err)
			return
		}
		slog.Info("Finished applying tenant migrations", "project", t.ExternalID, "migrations_executed", count, "duration_ms", time.Since(started).Milliseconds())
		if err = s.updateControlMigrationsRan(ctx, t.ExternalID, count); err != nil {
			slog.Warn("tenant health migration count update failed", "tenant", t.ExternalID, "error", err)
		}
	}()
}

type batchMessage struct {
	ID      string         `json:"id"`
	Topic   string         `json:"topic"`
	Event   string         `json:"event"`
	Payload map[string]any `json:"payload"`
	Private bool           `json:"private"`
}

func (s *Server) batchBroadcast(w http.ResponseWriter, r *http.Request, t tenant.Tenant, claims auth.Claims) {
	var body struct {
		Messages []batchMessage `json:"messages"`
	}
	if decodeLimitedJSON(r.Body, 8_000_000, &body) != nil || len(body.Messages) == 0 {
		writeJSON(w, 422, map[string]any{"message": "Invalid payload"})
		return
	}
	for _, m := range body.Messages {
		payload, _ := json.Marshal(m.Payload)
		if m.Topic == "" || m.Event == "" || m.Payload == nil || len(payload) > t.MaxPayloadSizeInKB*1000+500 {
			writeJSON(w, 422, map[string]any{"message": "Invalid payload"})
			return
		}
	}
	if !s.allowRate(r.Context(), t.ExternalID, "events", t.MaxEventsPerSecond, len(body.Messages), eventRatePeriod, s.limits.event(t.ExternalID)) {
		writeJSON(w, 429, map[string]any{"message": "Too many messages to broadcast, please reduce the batch size"})
		return
	}
	for _, m := range body.Messages {
		if m.Private && !s.canWrite(r.Context(), r, t, claims, m.Topic, "broadcast") {
			continue
		}
		payload := map[string]any{"payload": m.Payload, "event": m.Event, "type": "broadcast"}
		if m.ID != "" {
			payload["meta"] = map[string]any{"id": m.ID}
		}
		s.hub.BroadcastExternal(t.ExternalID, m.Topic, m.Private, payload)
		s.publishCluster(cluster.Event{Kind: "broadcast", TenantID: t.ExternalID, Channel: m.Topic, Private: m.Private, Payload: mustJSON(payload)})
	}
	w.WriteHeader(202)
}

func (s *Server) singleBroadcast(w http.ResponseWriter, r *http.Request, t tenant.Tenant, claims auth.Claims) {
	topic, event := r.PathValue("topic"), r.PathValue("event")
	private := r.URL.Query().Get("private") == "true"
	if topic == "" || event == "" {
		writeJSON(w, 422, map[string]any{"message": "Invalid payload"})
		return
	}
	if !s.allowRate(r.Context(), t.ExternalID, "events", t.MaxEventsPerSecond, 1, eventRatePeriod, s.limits.event(t.ExternalID)) {
		writeJSON(w, 429, map[string]any{"message": "You have exceeded your rate limit"})
		return
	}
	if private {
		allowed, err := s.authorizeWrite(r.Context(), r, t, claims, topic, "broadcast")
		if err != nil {
			writePrivateAuthorizationError(w, err)
			return
		}
		if !allowed {
			writeJSON(w, 403, map[string]any{"message": "Unauthorized"})
			return
		}
	}
	contentType := strings.Split(r.Header.Get("content-type"), ";")[0]
	switch contentType {
	case "application/octet-stream":
		raw, err := io.ReadAll(io.LimitReader(r.Body, int64(t.MaxPayloadSizeInKB*1000+501)))
		if err != nil || len(raw) > t.MaxPayloadSizeInKB*1000+500 {
			writeJSON(w, 422, map[string]any{"message": "Payload size exceeds tenant limit"})
			return
		}
		_, _ = s.hub.BroadcastExternalBinary(t.ExternalID, topic, private, event, 0, nil, raw)
		s.publishCluster(cluster.Event{Kind: "user_broadcast", TenantID: t.ExternalID, Channel: topic, Private: private, Event: event, Encoding: 0, Binary: raw})
	case "application/json", "":
		var payload any
		if decodeLimitedJSON(r.Body, int64(t.MaxPayloadSizeInKB*1000+500), &payload) != nil {
			writeJSON(w, 422, map[string]any{"message": "Invalid payload"})
			return
		}
		raw, _ := json.Marshal(payload)
		_, _ = s.hub.BroadcastExternalBinary(t.ExternalID, topic, private, event, 1, nil, raw)
		s.publishCluster(cluster.Event{Kind: "user_broadcast", TenantID: t.ExternalID, Channel: topic, Private: private, Event: event, Encoding: 1, Binary: raw})
	default:
		writeJSON(w, 415, map[string]any{"error": "Unsupported Media Type. Use application/json or application/octet-stream"})
		return
	}
	w.WriteHeader(202)
}

func decodeLimitedJSON(body io.Reader, limit int64, target any) error {
	raw, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(raw)) > limit {
		return fmt.Errorf("JSON body exceeds limit")
	}
	return json.Unmarshal(raw, target)
}

func (s *Server) canWrite(ctx context.Context, r *http.Request, t tenant.Tenant, claims auth.Claims, topic, extension string) bool {
	allowed, _ := s.authorizeWrite(ctx, r, t, claims, topic, extension)
	return allowed
}

func (s *Server) authorizeWrite(ctx context.Context, r *http.Request, t tenant.Tenant, claims auth.Claims, topic, extension string) (bool, error) {
	headers := map[string]string{}
	for k, v := range r.Header {
		if len(v) > 0 {
			headers[strings.ToLower(k)] = v[0]
		}
	}
	return s.tenantDB.AuthorizeWrite(ctx, t, topic, claims, headers, extension)
}

func writePrivateAuthorizationError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, tenantdb.ErrAuthorizationQueryCanceled):
		writeJSON(w, 422, map[string]any{"message": "Query canceled"})
	case errors.Is(err, tenantdb.ErrAuthorizationMissingPartition):
		writeJSON(w, 422, map[string]any{"message": "Missing messages partition"})
	case errors.Is(err, tenantdb.ErrAuthorizationPoolExhausted):
		writeJSON(w, 429, map[string]any{"message": "Connection pool exhausted"})
	case errors.Is(err, tenantdb.ErrTenantDatabaseTooManyConnections):
		writeJSON(w, 422, map[string]any{"message": "Tenant database has too many connections"})
	case errors.Is(err, tenantdb.ErrTenantDatabaseUnavailable):
		writeJSON(w, 422, map[string]any{"message": "Tenant database unavailable"})
	case errors.Is(err, tenantdb.ErrTenantConnectRateLimit):
		writeJSON(w, 422, map[string]any{"message": "Connect rate limit reached"})
	case errors.Is(err, tenantdb.ErrAuthorizationRLSPolicy):
		writeJSON(w, 422, map[string]any{"message": "RLS policy error"})
	default:
		writeJSON(w, 500, map[string]any{"message": "Unable to authorize broadcast"})
	}
}

func (s *Server) websocket(w http.ResponseWriter, r *http.Request) {
	t, err := s.tenantForRequest(r)
	if err != nil {
		http.Error(w, "tenant not found", http.StatusForbidden)
		return
	}
	token := r.Header.Get("x-api-key")
	if token == "" {
		token = r.URL.Query().Get("apikey")
	}
	claims, err := auth.VerifyTenant(token, t.JWTSecret, t.JWTJWKS, s.cfg.JWTClaimValidators)
	if err != nil || t.Suspend {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	clientID := newClientID()
	if !s.reserveConnection(r.Context(), t.ExternalID, clientID, t.MaxConcurrentUsers) {
		http.Error(w, "too many connections", http.StatusForbidden)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true, CompressionMode: websocket.CompressionContextTakeover})
	if err != nil {
		s.releaseConnection(clientID)
		return
	}
	headers := map[string]string{}
	for k, v := range r.Header {
		if len(v) > 0 {
			headers[strings.ToLower(k)] = v[0]
		}
	}
	v1 := strings.HasPrefix(r.URL.Query().Get("vsn"), "1.")
	c := newClient(s, clientID, conn, t, token, claims, headers, v1)
	s.register(c)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer c.close()
	defer conn.CloseNow()
	errCh := make(chan error, 1)
	go func() { errCh <- c.writer(ctx) }()
	go c.monitorHeartbeat(ctx)
	readErr := c.read(ctx)
	cancel()
	select {
	case <-errCh:
	case <-time.After(time.Second):
	}
	if websocket.CloseStatus(readErr) == -1 && readErr != nil {
		slog.Debug("websocket ended", "tenant", t.ExternalID, "error", readErr)
	}
}

func (s *Server) tenantForRequest(r *http.Request) (tenant.Tenant, error) {
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	id := strings.SplitN(host, ".", 2)[0]
	value, err := s.store.Get(r.Context(), id)
	if err == nil {
		trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("external_id", value.ExternalID))
		if metadata, ok := r.Context().Value(requestLogMetadataKey{}).(*requestLogMetadata); ok {
			metadata.externalID = value.ExternalID
		}
	}
	return value, err
}
func (s *Server) register(c *client) {
	s.clientsMu.Lock()
	delete(s.reservations, c.id)
	s.clients[c.id] = c
	s.clientsMu.Unlock()
	s.metric.ConnectionOpened(c.tenant.ExternalID)
	s.updateGauges()
}
func (s *Server) unregister(c *client) {
	s.clientsMu.Lock()
	delete(s.clients, c.id)
	delete(s.reservations, c.id)
	s.clientsMu.Unlock()
	s.metric.ConnectionClosed(c.tenant.ExternalID)
	if s.cluster != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.cluster.ReleaseConnection(ctx, c.id); err != nil {
			slog.Warn("release cluster connection failed", "tenant", c.tenant.ExternalID, "error", err)
		}
		cancel()
	}
	s.updateGauges()
}
func (s *Server) tenantConnectionCount(id string) int {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()
	n := 0
	for _, c := range s.clients {
		if c.tenant.ExternalID == id {
			n++
		}
	}
	for _, tenantID := range s.reservations {
		if tenantID == id {
			n++
		}
	}
	return n
}

func (s *Server) reserveConnection(ctx context.Context, tenantID, clientID string, limit int) bool {
	if s.cluster != nil {
		allowed, err := s.cluster.ReserveConnection(ctx, tenantID, clientID, limit)
		if err != nil {
			slog.Warn("reserve cluster connection failed", "tenant", tenantID, "error", err)
			return false
		}
		if !allowed {
			return false
		}
		s.clientsMu.Lock()
		s.reservations[clientID] = tenantID
		s.clientsMu.Unlock()
		return true
	}
	s.clientsMu.Lock()
	defer s.clientsMu.Unlock()
	count := 0
	for _, current := range s.clients {
		if current.tenant.ExternalID == tenantID {
			count++
		}
	}
	for _, currentTenant := range s.reservations {
		if currentTenant == tenantID {
			count++
		}
	}
	if limit > 0 && count >= limit {
		return false
	}
	s.reservations[clientID] = tenantID
	return true
}

func (s *Server) releaseConnection(clientID string) {
	s.clientsMu.Lock()
	delete(s.reservations, clientID)
	s.clientsMu.Unlock()
	if s.cluster != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.cluster.ReleaseConnection(ctx, clientID); err != nil {
			slog.Warn("release cluster connection reservation failed", "error", err)
		}
		cancel()
	}
}
func (s *Server) disconnectTenant(id, message string) {
	s.disconnectTenantLocal(id, message)
	s.publishCluster(cluster.Event{Kind: "disconnect", TenantID: id, Payload: mustJSON(message)})
}

func (s *Server) disconnectTenantLocal(id, message string) {
	s.hub.DisconnectTenant(id, message)
	s.clientsMu.RLock()
	clients := []*client{}
	for _, c := range s.clients {
		if c.tenant.ExternalID == id {
			clients = append(clients, c)
		}
	}
	s.clientsMu.RUnlock()
	for _, c := range clients {
		if c.conn != nil {
			_ = c.conn.Close(websocket.StatusGoingAway, message)
		} else {
			c.close()
		}
	}
}

func (s *Server) publishCluster(event cluster.Event) {
	if s.cluster == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.cluster.Publish(ctx, event); err != nil {
		slog.Warn("cluster publish failed", "kind", event.Kind, "tenant", event.TenantID, "error", err)
	}
}

func (s *Server) handleClusterEvent(event cluster.Event) error {
	switch event.Kind {
	case "broadcast":
		var payload any
		if json.Unmarshal(event.Payload, &payload) == nil {
			s.hub.BroadcastExternal(event.TenantID, event.Channel, event.Private, payload)
		}
	case "user_broadcast":
		_, _ = s.hub.BroadcastExternalBinary(event.TenantID, event.Channel, event.Private, event.Event, event.Encoding, event.Metadata, event.Binary)
	case "raw":
		s.hub.RawBroadcastExternal(event.TenantID, event.Channel, event.Private, event.Binary)
	case "disconnect":
		var message string
		_ = json.Unmarshal(event.Payload, &message)
		s.disconnectTenantLocal(event.TenantID, message)
	case "presence_track":
		var body struct {
			Key     string         `json:"key"`
			Ref     string         `json:"ref"`
			Payload map[string]any `json:"payload"`
		}
		if json.Unmarshal(event.Payload, &body) == nil {
			s.hub.TrackRemote(event.SenderID, event.TenantID, event.Channel, event.Private, body.Key, body.Ref, body.Payload)
		}
	case "presence_untrack":
		s.hub.UntrackRemote(event.SenderID, event.TenantID, event.Channel, event.Private)
	case "cdc_change":
		var change cdc.Change
		if err := decodeExactJSON(event.Payload, &change); err != nil {
			return fmt.Errorf("decode cluster CDC change: %w", err)
		}
		return s.cdc.EmitTenant(event.TenantID, change)
	case "cdc_changes":
		var changes []cdc.Change
		if err := decodeExactJSON(event.Payload, &changes); err != nil {
			slog.Warn("cluster CDC batch decode failed", "tenant", event.TenantID, "error", err)
			return fmt.Errorf("decode cluster CDC batch: %w", err)
		} else {
			s.metric.RecordCDCStage("relay_received", len(changes))
			if len(changes) > 1 {
				slog.Debug("cluster CDC batch received", "tenant", event.TenantID, "changes", len(changes))
			}
			if err = s.cdc.EmitTenantBatch(event.TenantID, changes); err != nil {
				return fmt.Errorf("deliver cluster CDC batch: %w", err)
			}
		}
	case "cdc_stream_reset":
		var reason string
		_ = json.Unmarshal(event.Payload, &reason)
		s.cdc.NotifyReset(event.TenantID, reason)
	case "longpoll_request":
		if s.cluster != nil && event.Event == s.cluster.NodeID() {
			go s.handleRemoteLongPollRequest(event)
		}
	case "longpoll_response":
		if s.cluster != nil && event.Event == s.cluster.NodeID() {
			s.deliverRemoteLongPollResponse(event)
		}
	case "metrics_request":
		go s.handleMetricsRequest(event)
	case "metrics_response":
		s.handleMetricsResponse(event)
	case "control_request":
		go s.handleControlRequest(event)
	case "control_response":
		s.handleControlResponse(event)
	case "cdc_owner_request":
		go s.handleCDCOwnerRequest(event)
	case "cdc_owner_response":
		s.handleCDCOwnerResponse(event)
	case "cdc_release":
		s.cdc.StopTenant(event.TenantID)
	case "rate_reset":
		var kinds []string
		if json.Unmarshal(event.Payload, &kinds) == nil {
			s.limits.resetKinds(event.TenantID, kinds)
			if s.cluster != nil {
				s.cluster.ClearRateLeases(event.TenantID, kinds...)
			}
		}
	}
	return nil
}

func decodeExactJSON(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(target)
}

func mustJSON(value any) json.RawMessage {
	raw, _ := json.Marshal(value)
	return raw
}
func (s *Server) updateGauges() {
	connections, channels := s.hub.Counts()
	s.clientsMu.RLock()
	if len(s.clients) > connections {
		connections = len(s.clients)
	}
	s.clientsMu.RUnlock()
	s.metric.Connections.Set(float64(connections))
	s.metric.Channels.Set(float64(channels))
	if s.gaugeRefresh != nil {
		select {
		case s.gaugeRefresh <- struct{}{}:
		default:
		}
	}
}

func (s *Server) runClusterGaugeUpdater(ctx context.Context) {
	defer close(s.gaugeDone)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.gaugeRefresh:
		case <-ticker.C:
		}
		queryCtx, cancel := context.WithTimeout(ctx, time.Second)
		counts, err := s.cluster.ConnectionCounts(queryCtx)
		cancel()
		if err == nil {
			s.metric.SetClusterConnections(counts)
		}
	}
}
func (s *Server) broadcastRaw(sub *hub.Subscription, frame []byte) { s.hub.RawBroadcast(sub, frame) }

func (s *Server) subscribeCDC(ctx context.Context, c *client, ch *channel) error {
	subscriptions := make([]tenantdb.ChangeSubscription, 0, len(ch.postgres))
	for _, change := range ch.postgres {
		subscriptions = append(subscriptions, tenantdb.ChangeSubscription{Event: change.Event, Schema: change.Schema, Table: change.Table, Filter: change.Filter, Select: change.Select})
	}
	if len(subscriptions) > 0 {
		if err := s.tenantDB.ValidateChangeSubscriptions(ctx, c.tenant, ch.claims, subscriptions); err != nil {
			return err
		}
	}
	// A tenant without postgres_cdc_rls can still use ordinary WebSocket and
	// HTTP Broadcast/Presence. There is no database Broadcast stream or change
	// subscription to own in that configuration, so do not start a worker that
	// can only retry an impossible connection.
	if _, ok := c.tenant.PostgresSettings(); !ok {
		return nil
	}
	resetSlot := true
	// All of a tenant's channels are dispatched together (DispatchGroup), so a
	// change batch is authorized for every subscriber in one round trip.
	member := &cdcMember{c: c, ch: ch}
	if s.cluster != nil {
		previous, err := s.cluster.RegisterCDCSubscription(ctx, c.tenant.ExternalID, ch.sub.ID)
		if err != nil {
			return err
		}
		resetSlot = previous == 0
		owner, err := s.cdcOwner(ctx, c.tenant)
		if err != nil {
			_, _ = s.cluster.UnregisterCDCSubscription(context.Background(), c.tenant.ExternalID, ch.sub.ID)
			return err
		}
		if owner != s.cluster.NodeID() {
			s.cdc.AddPassiveGroupMember(c.tenant, ch.sub.ID, s, member)
			if err = s.ensureCDCOwner(ctx, owner, c.tenant, resetSlot); err != nil {
				s.cdc.RemovePassive(c.tenant.ExternalID, ch.sub.ID)
				_, _ = s.cluster.UnregisterCDCSubscription(context.Background(), c.tenant.ExternalID, ch.sub.ID)
				return err
			}
			return nil
		}
	}
	err := s.cdc.AddGroupMember(ctx, c.tenant, ch.sub.ID, resetSlot, s, member)
	if err != nil && s.cluster != nil {
		_, _ = s.cluster.UnregisterCDCSubscription(context.Background(), c.tenant.ExternalID, ch.sub.ID)
	}
	return err
}
func (s *Server) unsubscribeCDC(c *client, ch *channel) {
	if _, ok := c.tenant.PostgresSettings(); !ok {
		return
	}
	s.cdc.Remove(c.tenant.ExternalID, ch.sub.ID)
	s.cdc.RemovePassive(c.tenant.ExternalID, ch.sub.ID)
	if s.cluster != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		remaining, err := s.cluster.UnregisterCDCSubscription(ctx, c.tenant.ExternalID, ch.sub.ID)
		if err != nil {
			slog.Warn("unregister cluster CDC subscription failed", "tenant", c.tenant.ExternalID, "error", err)
		} else if remaining == 0 {
			s.releaseCDCOwner(c.tenant.ExternalID)
			go func(t tenant.Tenant) {
				maintenanceCtx, maintenanceCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer maintenanceCancel()
				if err := s.cdc.AdvanceIdleSlot(maintenanceCtx, t); err != nil && !errors.Is(err, context.DeadlineExceeded) {
					slog.Warn("advance idle CDC slot failed", "tenant", t.ExternalID, "error", err)
				}
			}(c.tenant)
		}
		cancel()
	}
}
func projectChange(change cdc.Change, selected []string, access tenantdb.ChangeAccess, recordTooLarge bool) cdc.Change {
	change.Xid = 0 // internal; never sent to clients
	wanted := map[string]bool{}
	if len(selected) > 0 {
		for _, name := range selected {
			wanted[name] = true
		}
	}
	allowed := func(name string) bool {
		if !access.Selectable[name] {
			return false
		}
		if change.EventType == "DELETE" && access.RLSEnabled && !access.PrimaryKey[name] {
			return false
		}
		return len(wanted) == 0 || wanted[name] || access.PrimaryKey[name]
	}
	columns := make([]cdc.Column, 0, len(change.Columns))
	for _, column := range change.Columns {
		if allowed(column.Name) {
			columns = append(columns, column)
		}
	}
	filterRow := func(row map[string]any) map[string]any {
		if len(row) == 0 {
			return nil
		}
		out := map[string]any{}
		for name, value := range row {
			if allowed(name) {
				clientValue := clientChangeValue(access.ColumnTypes[name], value)
				if recordTooLarge && !smallRecordValue(clientValue) {
					continue
				}
				out[name] = clientValue
			}
		}
		return out
	}
	change.Columns = columns
	change.New = filterRow(change.New)
	change.Old = filterRow(change.Old)
	if len(access.Errors) > 0 {
		change.Errors = access.Errors
		change.Columns = nil
		change.New = nil
		change.Old = nil
	} else if recordTooLarge {
		change.Errors = []string{"Error 413: Payload Too Large"}
	}
	return change
}

const defaultPollMaxRecordBytes = 1_048_576

func pollMaxRecordBytes(t tenant.Tenant) int {
	settings, ok := t.PostgresSettings()
	if !ok {
		return defaultPollMaxRecordBytes
	}
	value, ok := settings["poll_max_record_bytes"]
	if !ok {
		return defaultPollMaxRecordBytes
	}
	switch value := value.(type) {
	case int:
		return value
	case int32:
		return int(value)
	case int64:
		return int(value)
	case float64:
		return int(value)
	case json.Number:
		parsed, err := strconv.Atoi(value.String())
		if err == nil {
			return parsed
		}
	case string:
		parsed, err := strconv.Atoi(value)
		if err == nil {
			return parsed
		}
	}
	return defaultPollMaxRecordBytes
}

func changeExceedsMaxRecordBytes(change cdc.Change, maxBytes int) bool {
	if maxBytes < 0 {
		return false
	}
	change.Xid = 0 // not part of the client payload the limit applies to
	raw, err := json.Marshal(change)
	return err == nil && len(raw) > maxBytes
}

func smallRecordValue(value any) bool {
	raw, err := json.Marshal(value)
	return err == nil && len(raw) <= 64
}

func clientChangeValue(typeName string, value any) any {
	switch typeName {
	case "bytea":
		if raw, ok := value.([]byte); ok {
			return hex.EncodeToString(raw)
		}
	case "timestamp with time zone":
		if value, ok := value.(time.Time); ok {
			return value.UTC().Format("2006-01-02T15:04:05.999999-07:00")
		}
	case "timestamp without time zone":
		if value, ok := value.(time.Time); ok {
			return value.Format("2006-01-02T15:04:05.999999")
		}
	}
	return value
}

func protocolMessage(topic, event string, payload any) protocol.Frame {
	return protocol.Message(topic, event, payload)
}

type databaseBroadcast struct {
	id       string
	topic    string
	event    string
	private  bool
	encoding byte
	body     []byte
}

func parseDatabaseBroadcast(row map[string]any) (databaseBroadcast, bool) {
	idValue, idPresent := row["id"]
	insertedAt, insertedAtPresent := row["inserted_at"]
	topic, topicOK := row["topic"].(string)
	event, eventOK := row["event"].(string)
	private, privateOK := row["private"].(bool)
	id := fmt.Sprint(idValue)
	if !idPresent || idValue == nil || id == "" || !insertedAtPresent || insertedAt == nil || !topicOK || topic == "" || !eventOK || event == "" || !privateOK {
		return databaseBroadcast{}, false
	}
	if raw, ok := row["binary_payload"].([]byte); ok {
		return databaseBroadcast{id: id, topic: topic, event: event, private: private, encoding: 0, body: append([]byte(nil), raw...)}, true
	}
	payload, payloadPresent := row["payload"]
	if !payloadPresent || payload == nil {
		return databaseBroadcast{}, false
	}
	if raw, ok := payload.(string); ok {
		return databaseBroadcast{id: id, topic: topic, event: event, private: private, encoding: 1, body: []byte(raw)}, true
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return databaseBroadcast{}, false
	}
	return databaseBroadcast{id: id, topic: topic, event: event, private: private, encoding: 1, body: raw}, true
}

func (s *Server) admitCDCChange(t tenant.Tenant, change cdc.Change) bool {
	s.metric.RecordCDCStage("replication_decoded", 1)
	if change.Schema != "realtime" || change.EventType != "INSERT" || change.Table != "messages" && !strings.HasPrefix(change.Table, "messages_") {
		return true
	}
	message, ok := parseDatabaseBroadcast(change.New)
	if !ok {
		s.metric.RecordError(t.ExternalID, "InvalidDatabaseBroadcast")
		return false
	}
	if !s.acceptDatabaseMessage("admission:" + t.ExternalID + ":" + message.id) {
		return false
	}
	// :erlang.external_size/1 for a binary includes the external-term version,
	// binary tag and four-byte length in addition to the payload bytes.
	if len(message.body)+6 > t.MaxPayloadSizeInKB*1000+500 {
		s.metric.RecordError(t.ExternalID, "DatabaseBroadcastPayloadTooLarge")
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	allowed := s.allowRate(ctx, t.ExternalID, "events", t.MaxEventsPerSecond, 1, eventRatePeriod, s.limits.event(t.ExternalID))
	cancel()
	if !allowed {
		s.metric.RecordError(t.ExternalID, "DatabaseBroadcastRateLimit")
		return false
	}
	s.metric.RecordEvent(t.ExternalID)
	s.metric.ObservePayload(t.ExternalID, "broadcast", len(message.body))
	return true
}

func (s *Server) dispatchDatabaseBroadcast(t tenant.Tenant, row map[string]any) {
	s.dispatchDatabaseBroadcastForTenant(t.ExternalID, row)
}

func (s *Server) dispatchDatabaseBroadcastForTenant(tenantID string, row map[string]any) {
	message, ok := parseDatabaseBroadcast(row)
	if !ok {
		return
	}
	key := tenantID + ":" + message.id
	if !s.acceptDatabaseMessage(key) {
		return
	}
	metadata, _ := json.Marshal(map[string]any{"id": message.id})
	_, _ = s.hub.BroadcastExternalBinary(tenantID, message.topic, message.private, message.event, message.encoding, metadata, message.body)
}

func (s *Server) acceptDatabaseMessage(key string) bool {
	now := time.Now()
	s.dedupeMu.Lock()
	defer s.dedupeMu.Unlock()
	if at, ok := s.dedupe[key]; ok && now.Sub(at) < time.Minute {
		return false
	}
	s.dedupe[key] = now
	if len(s.dedupe) > 10_000 {
		for k, at := range s.dedupe {
			if now.Sub(at) > time.Minute {
				delete(s.dedupe, k)
			}
		}
	}
	return true
}

func matchChange(sub postgresChange, c cdc.Change) bool {
	if sub.Event != "" && sub.Event != "*" && !strings.EqualFold(sub.Event, c.EventType) {
		return false
	}
	if sub.Schema != "" && sub.Schema != "*" && sub.Schema != c.Schema {
		return false
	}
	if sub.Table != "" && sub.Table != "*" && sub.Table != c.Table {
		return false
	}
	return true
}
func matchFilter(filter string, c cdc.Change) bool {
	for _, expression := range splitFilters(filter) {
		if !matchOneFilter(expression, c) {
			return false
		}
	}
	return filter != ""
}

func matchOneFilter(filter string, c cdc.Change) bool {
	parts := strings.SplitN(filter, "=", 2)
	if len(parts) != 2 {
		return false
	}
	field, expr := parts[0], parts[1]
	opval := strings.SplitN(expr, ".", 2)
	if len(opval) != 2 {
		return false
	}
	value, ok := c.New[field]
	if !ok {
		value, ok = c.Old[field]
	}
	if !ok {
		return false
	}
	actual := fmt.Sprint(value)
	op, want := opval[0], opval[1]
	negate := false
	if op == "not" {
		nested := strings.SplitN(want, ".", 2)
		if len(nested) != 2 {
			return false
		}
		op, want, negate = nested[0], nested[1], true
	}
	matched := false
	switch op {
	case "eq":
		matched = actual == want
	case "neq":
		matched = actual != want
	case "in":
		want = strings.Trim(want, "()")
		values := strings.Split(want, ",")
		if len(values) > 100 {
			return false
		}
		for _, v := range values {
			if actual == strings.Trim(strings.TrimSpace(v), `"`) {
				matched = true
				break
			}
		}
	case "is":
		switch want {
		case "null", "unknown":
			matched = value == nil
		case "true", "false":
			matched = strings.EqualFold(actual, want)
		}
	case "isdistinct":
		matched = actual != want
	case "like", "ilike":
		pattern := regexp.QuoteMeta(want)
		pattern = strings.ReplaceAll(pattern, "%", ".*")
		pattern = strings.ReplaceAll(pattern, "_", ".")
		if op == "ilike" {
			pattern = "(?i)" + pattern
		}
		matched, _ = regexp.MatchString("^"+pattern+"$", actual)
	case "match", "imatch":
		pattern := want
		if op == "imatch" {
			pattern = "(?i)" + pattern
		}
		matched, _ = regexp.MatchString(pattern, actual)
	case "gt", "gte", "lt", "lte":
		a, e1 := strconv.ParseFloat(actual, 64)
		b, e2 := strconv.ParseFloat(want, 64)
		if e1 != nil || e2 != nil {
			return false
		}
		switch op {
		case "gt":
			matched = a > b
		case "gte":
			matched = a >= b
		case "lt":
			matched = a < b
		default:
			matched = a <= b
		}
	default:
		return false
	}
	if negate {
		return !matched
	}
	return matched
}

func splitFilters(filter string) []string {
	var out []string
	start, depth := 0, 0
	for i, r := range filter {
		switch r {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				out = append(out, strings.TrimSpace(filter[start:i]))
				start = i + 1
			}
		}
	}
	out = append(out, strings.TrimSpace(filter[start:]))
	return out
}

func (s *Server) instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		logMetadata := &requestLogMetadata{}
		r = r.WithContext(context.WithValue(r.Context(), requestLogMetadataKey{}, logMetadata))
		id := requestID(r, s.cfg.RequestIDBaggageKey)
		w.Header().Set("x-request-id", id)
		span := trace.SpanFromContext(r.Context())
		span.SetAttributes(attribute.String("request_id", id))
		rec := &statusWriter{ResponseWriter: w, status: 200}
		next.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		spanName := route
		if !strings.HasPrefix(route, r.Method+" ") {
			spanName = r.Method + " " + route
		}
		span.SetName(spanName)
		span.SetAttributes(attribute.String("http.route", route))
		s.metric.HTTPRequests.WithLabelValues(r.Method, route, strconv.Itoa(rec.status)).Inc()
		s.metric.HTTPDuration.WithLabelValues(r.Method, route).Observe(time.Since(start).Seconds())
		logAttrs := []any{
			"request_id", id, "method", r.Method, "route", route,
			"status", rec.status, "duration_ms", float64(time.Since(start).Microseconds()) / 1000,
		}
		if logMetadata.externalID != "" {
			logAttrs = append(logAttrs, "external_id", logMetadata.externalID, "project", logMetadata.externalID)
		}
		slog.InfoContext(r.Context(), "request completed", logAttrs...)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

type requestLogMetadata struct {
	externalID string
}

type requestLogMetadataKey struct{}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(code int) { w.status = code; w.ResponseWriter.WriteHeader(code) }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("content-type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	raw, err := json.Marshal(v)
	if err == nil {
		_, _ = w.Write(raw)
	}
}
func serverError(w http.ResponseWriter, err error) {
	slog.Error("request failed", "error", err)
	writeJSON(w, 500, map[string]any{"message": "Internal server error"})
}
func (s *Server) featureFlagEnabled(ctx context.Context, t tenant.Tenant, name string) bool {
	enabled := false
	flags, err := s.store.ListFeatureFlags(ctx)
	if err != nil {
		slog.Warn("list feature flags for tenant migration failed", "tenant", t.ExternalID, "error", err)
	} else {
		for _, flag := range flags {
			if flag.Name == name {
				enabled = flag.Enabled
				break
			}
		}
	}
	if override, ok := t.FeatureFlags[name].(bool); ok {
		return override
	}
	return enabled
}

func defaultBools(in *tenant.Upsert) {
	if in.Suspend == nil {
		v := false
		in.Suspend = &v
	}
	if in.PrivateOnly == nil {
		v := false
		in.PrivateOnly = &v
	}
	if in.PresenceEnabled == nil {
		v := false
		in.PresenceEnabled = &v
	}
	if in.FeatureFlags == nil {
		in.FeatureFlags = map[string]any{}
	}
}
func mergeUpdate(in *tenant.Upsert, t tenant.Tenant) {
	if in.ExternalID == "" {
		in.ExternalID = t.ExternalID
	}
	if in.Name == nil {
		in.Name = &t.Name
	}
	if in.JWTSecret == nil && in.JWTJWKS == nil {
		in.JWTSecret = t.JWTSecret
		in.JWTJWKS = t.JWTJWKS
	}
	if in.PostgresCDCDefault == nil {
		in.PostgresCDCDefault = &t.PostgresCDCDefault
	}
	fillInt(&in.MaxConcurrentUsers, t.MaxConcurrentUsers)
	fillInt(&in.MaxEventsPerSecond, t.MaxEventsPerSecond)
	fillInt(&in.MaxPresenceEventsPerSecond, t.MaxPresenceEventsPerSecond)
	fillInt(&in.MaxPayloadSizeInKB, t.MaxPayloadSizeInKB)
	fillInt(&in.MaxBytesPerSecond, t.MaxBytesPerSecond)
	fillInt(&in.MaxChannelsPerClient, t.MaxChannelsPerClient)
	fillInt(&in.MaxJoinsPerSecond, t.MaxJoinsPerSecond)
	fillBool(&in.Suspend, t.Suspend)
	fillBool(&in.PrivateOnly, t.PrivateOnly)
	fillBool(&in.PresenceEnabled, t.PresenceEnabled)
	if in.BroadcastAdapter == nil {
		in.BroadcastAdapter = &t.BroadcastAdapter
	}
	if in.MaxClientPresenceEventsPerWindow == nil {
		in.MaxClientPresenceEventsPerWindow = t.MaxClientPresenceEventsPerWindow
	}
	if in.ClientPresenceWindowMS == nil {
		in.ClientPresenceWindowMS = t.ClientPresenceWindowMS
	}
	if in.FeatureFlags == nil {
		in.FeatureFlags = t.FeatureFlags
	}
	if in.Extensions == nil {
		in.Extensions = &t.Extensions
	}
}
func fillInt(v **int, f int) {
	if *v == nil {
		*v = &f
	}
}
func fillBool(v **bool, f bool) {
	if *v == nil {
		*v = &f
	}
}
func headerMap(r *http.Request) map[string]string {
	m := map[string]string{}
	for k, v := range r.Header {
		if len(v) > 0 {
			m[strings.ToLower(k)] = v[0]
		}
	}
	return m
}
