package metrics

import (
	"bytes"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
)

type Metrics struct {
	Registry *prometheus.Registry

	Connections prometheus.Gauge
	Channels    prometheus.Gauge

	ConnectionsByTenant        *prometheus.GaugeVec
	ConnectionsClusterByTenant *prometheus.GaugeVec
	GlobalConnections          prometheus.Gauge
	GlobalConnectionsCluster   prometheus.Gauge
	TenantsConnected           prometheus.Gauge

	ChannelEvents         *prometheus.CounterVec
	ChannelPresenceEvents *prometheus.CounterVec
	ChannelDBEvents       *prometheus.CounterVec
	ChannelJoins          *prometheus.CounterVec
	ChannelErrors         *prometheus.CounterVec
	InputBytes            *prometheus.CounterVec
	OutputBytes           *prometheus.CounterVec

	GlobalEvents         prometheus.Counter
	GlobalPresenceEvents prometheus.Counter
	GlobalDBEvents       prometheus.Counter
	GlobalJoins          prometheus.Counter
	GlobalErrors         *prometheus.CounterVec
	GlobalInputBytes     prometheus.Counter
	GlobalOutputBytes    prometheus.Counter
	CDCPipelineEvents    *prometheus.CounterVec
	CDCDelivery          prometheus.Histogram
	CDCStreaming         *prometheus.GaugeVec
	CDCReplicationLag    *prometheus.GaugeVec
	CDCOldestPending     *prometheus.GaugeVec

	HTTPRequests      *prometheus.CounterVec
	HTTPDuration      *prometheus.HistogramVec
	PayloadSize       *prometheus.HistogramVec
	TenantPayloadSize *prometheus.HistogramVec

	mu                sync.Mutex
	tenantConnections map[string]int
	clusterTenants    map[string]struct{}
	vacantSince       map[string]time.Time
}

type BillingSnapshot struct {
	Tenant           string
	Connected        float64
	ConnectedCluster float64
	Events           float64
	PresenceEvents   float64
	DBEvents         float64
}

// EncodeScope renders either tenant-labelled or global metric families using
// the Prometheus text format expected by the native metrics pusher.
func (m *Metrics) EncodeScope(tenantScope bool) ([]byte, error) {
	families, err := m.Registry.Gather()
	if err != nil {
		return nil, err
	}
	var output bytes.Buffer
	for _, family := range families {
		hasTenant := false
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "tenant" {
					hasTenant = true
					break
				}
			}
			if hasTenant {
				break
			}
		}
		if hasTenant != tenantScope {
			continue
		}
		if _, err = expfmt.MetricFamilyToText(&output, family); err != nil {
			return nil, err
		}
	}
	return output.Bytes(), nil
}

func New(region string) *Metrics {
	labels := prometheus.Labels{"region": region}
	buckets := []float64{250, 500, 1000, 3000, 5000, 10_000, 25_000, 100_000, 500_000, 1_000_000, 3_000_000}
	m := &Metrics{Registry: prometheus.NewRegistry(), tenantConnections: map[string]int{}, clusterTenants: map[string]struct{}{}, vacantSince: map[string]time.Time{}}
	m.Connections = prometheus.NewGauge(prometheus.GaugeOpts{Name: "realtime_connected_clients", Help: "Current local transport clients.", ConstLabels: labels})
	m.Channels = prometheus.NewGauge(prometheus.GaugeOpts{Name: "realtime_connected_channels", Help: "Current local joined channels.", ConstLabels: labels})
	m.ConnectionsByTenant = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "realtime_connections_connected", Help: "Node connected clients for a tenant.", ConstLabels: labels}, []string{"tenant"})
	m.ConnectionsClusterByTenant = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "realtime_connections_connected_cluster", Help: "Cluster connected clients for a tenant; local count when clustering is disabled.", ConstLabels: labels}, []string{"tenant"})
	m.GlobalConnections = prometheus.NewGauge(prometheus.GaugeOpts{Name: "realtime_connections_global_connected", Help: "Node connected clients across tenants.", ConstLabels: labels})
	m.GlobalConnectionsCluster = prometheus.NewGauge(prometheus.GaugeOpts{Name: "realtime_connections_global_connected_cluster", Help: "Cluster connected clients across tenants; local count when clustering is disabled.", ConstLabels: labels})
	m.TenantsConnected = prometheus.NewGauge(prometheus.GaugeOpts{Name: "realtime_tenants_connected", Help: "Tenants with a local connected client.", ConstLabels: labels})
	m.ChannelEvents = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_channel_events", Help: "Messages handled on Realtime channels.", ConstLabels: labels}, []string{"tenant"})
	m.ChannelPresenceEvents = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_channel_presence_events", Help: "Presence messages handled on Realtime channels.", ConstLabels: labels}, []string{"tenant"})
	m.ChannelDBEvents = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_channel_db_events", Help: "Database changes delivered to Realtime channels.", ConstLabels: labels}, []string{"tenant"})
	m.ChannelJoins = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_channel_joins", Help: "Successful Realtime channel joins.", ConstLabels: labels}, []string{"tenant"})
	m.ChannelErrors = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_channel_error", Help: "Realtime channel errors.", ConstLabels: labels}, []string{"tenant", "code"})
	m.InputBytes = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_channel_input_bytes", Help: "Socket bytes received.", ConstLabels: labels}, []string{"tenant"})
	m.OutputBytes = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_channel_output_bytes", Help: "Socket bytes sent.", ConstLabels: labels}, []string{"tenant"})
	m.GlobalEvents = prometheus.NewCounter(prometheus.CounterOpts{Name: "realtime_channel_global_events", Help: "Messages handled across tenants.", ConstLabels: labels})
	m.GlobalPresenceEvents = prometheus.NewCounter(prometheus.CounterOpts{Name: "realtime_channel_global_presence_events", Help: "Presence messages handled across tenants.", ConstLabels: labels})
	m.GlobalDBEvents = prometheus.NewCounter(prometheus.CounterOpts{Name: "realtime_channel_global_db_events", Help: "Database changes delivered across tenants.", ConstLabels: labels})
	m.GlobalJoins = prometheus.NewCounter(prometheus.CounterOpts{Name: "realtime_channel_global_joins", Help: "Successful channel joins across tenants.", ConstLabels: labels})
	m.GlobalErrors = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_channel_global_error", Help: "Realtime channel errors across tenants.", ConstLabels: labels}, []string{"code"})
	m.GlobalInputBytes = prometheus.NewCounter(prometheus.CounterOpts{Name: "realtime_channel_global_input_bytes", Help: "Socket bytes received across tenants.", ConstLabels: labels})
	m.GlobalOutputBytes = prometheus.NewCounter(prometheus.CounterOpts{Name: "realtime_channel_global_output_bytes", Help: "Socket bytes sent across tenants.", ConstLabels: labels})
	m.CDCPipelineEvents = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_cdc_pipeline_events_total", Help: "PostgreSQL Changes observed at each bounded pipeline stage.", ConstLabels: labels}, []string{"stage"})
	for _, stage := range []string{
		"authorization_error", "enqueue_failed", "rate_limited", "relay_persist_error", "relay_persisted", "relay_received",
		"replication_decoded", "rls_hidden", "rls_recovered", "rls_retried", "rls_visible", "stream_reset", "subscriber_enqueued",
		"subscriber_prefiltered", "subscriber_received",
	} {
		m.CDCPipelineEvents.WithLabelValues(stage).Add(0)
	}
	m.CDCDelivery = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "realtime_cdc_delivery_seconds", Help: "Time from the commit of the oldest change in a batch to the batch's delivery to subscribers, by the database's commit timestamp (clock skew between database and Realtime shifts it). Its count is the number of batches the stream owners delivered.", ConstLabels: labels,
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}})
	m.CDCStreaming = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "realtime_cdc_streaming", Help: "1 while this node streams a tenant's PostgreSQL changes, 0 while it is reconnecting; absent when another node owns the stream or the tenant has no subscribers.", ConstLabels: labels}, []string{"tenant"})
	m.CDCReplicationLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "realtime_cdc_replication_lag_bytes", Help: "WAL the server has written past the position this node has acknowledged for a tenant's stream.", ConstLabels: labels}, []string{"tenant"})
	m.CDCOldestPending = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "realtime_cdc_oldest_pending_seconds", Help: "Age, by commit timestamp, of the oldest change of a tenant not yet delivered; 0 when everything received was delivered.", ConstLabels: labels}, []string{"tenant"})
	m.HTTPRequests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "realtime_http_requests_total", Help: "HTTP requests.", ConstLabels: labels}, []string{"method", "route", "status"})
	m.HTTPDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "realtime_http_request_duration_seconds", Help: "HTTP request latency.", ConstLabels: labels}, []string{"method", "route"})
	m.PayloadSize = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "realtime_payload_size", Help: "Payload size across tenants.", ConstLabels: labels, Buckets: buckets}, []string{"message_type"})
	m.TenantPayloadSize = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "realtime_tenants_payload_size", Help: "Tenant payload size.", ConstLabels: labels, Buckets: buckets}, []string{"tenant", "message_type"})
	m.Registry.MustRegister(
		m.Connections, m.Channels,
		m.ConnectionsByTenant, m.ConnectionsClusterByTenant, m.GlobalConnections, m.GlobalConnectionsCluster, m.TenantsConnected,
		m.ChannelEvents, m.ChannelPresenceEvents, m.ChannelDBEvents, m.ChannelJoins, m.ChannelErrors, m.InputBytes, m.OutputBytes,
		m.GlobalEvents, m.GlobalPresenceEvents, m.GlobalDBEvents, m.GlobalJoins, m.GlobalErrors, m.GlobalInputBytes, m.GlobalOutputBytes, m.CDCPipelineEvents,
		m.CDCDelivery, m.CDCStreaming, m.CDCReplicationLag, m.CDCOldestPending,
		m.HTTPRequests, m.HTTPDuration, m.PayloadSize, m.TenantPayloadSize,
		prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
	)
	return m
}

func (m *Metrics) ConnectionOpened(tenant string) {
	m.mu.Lock()
	delete(m.vacantSince, tenant)
	m.tenantConnections[tenant]++
	count, tenants, total := m.connectionCountsLocked(tenant)
	m.mu.Unlock()
	m.setConnections(tenant, count, tenants, total)
}

func (m *Metrics) ConnectionClosed(tenant string) {
	m.mu.Lock()
	if m.tenantConnections[tenant] <= 1 {
		delete(m.tenantConnections, tenant)
		if _, connectedRemotely := m.clusterTenants[tenant]; !connectedRemotely {
			m.vacantSince[tenant] = time.Now()
		}
	} else {
		m.tenantConnections[tenant]--
	}
	count, tenants, total := m.connectionCountsLocked(tenant)
	m.mu.Unlock()
	m.setConnections(tenant, count, tenants, total)
}

func (m *Metrics) connectionCountsLocked(tenant string) (int, int, int) {
	total := 0
	for _, value := range m.tenantConnections {
		total += value
	}
	return m.tenantConnections[tenant], len(m.tenantConnections), total
}

func (m *Metrics) setConnections(tenant string, count, tenants, total int) {
	m.ConnectionsByTenant.WithLabelValues(tenant).Set(float64(count))
	m.ConnectionsClusterByTenant.WithLabelValues(tenant).Set(float64(count))
	m.GlobalConnections.Set(float64(total))
	m.GlobalConnectionsCluster.Set(float64(total))
	m.TenantsConnected.Set(float64(tenants))
}

func (m *Metrics) SetClusterConnections(counts map[string]int) {
	m.mu.Lock()
	previous := m.clusterTenants
	next := make(map[string]struct{}, len(counts))
	total := 0
	for tenant, count := range counts {
		next[tenant] = struct{}{}
		delete(m.vacantSince, tenant)
		total += count
		m.ConnectionsClusterByTenant.WithLabelValues(tenant).Set(float64(count))
	}
	for tenant := range previous {
		if _, ok := next[tenant]; !ok {
			m.ConnectionsClusterByTenant.WithLabelValues(tenant).Set(0)
			if m.tenantConnections[tenant] == 0 {
				if _, tracked := m.vacantSince[tenant]; !tracked {
					m.vacantSince[tenant] = time.Now()
				}
			}
		}
	}
	m.clusterTenants = next
	m.mu.Unlock()
	m.GlobalConnectionsCluster.Set(float64(total))
}

// CleanupVacant removes tenant-labelled series that have had neither local nor
// cluster connections since before the cutoff. Global counters are retained.
func (m *Metrics) CleanupVacant(cutoff time.Time) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	removed := make([]string, 0)
	for tenant, since := range m.vacantSince {
		if !since.Before(cutoff) || m.tenantConnections[tenant] > 0 {
			continue
		}
		if _, connected := m.clusterTenants[tenant]; connected {
			continue
		}
		m.ConnectionsByTenant.DeleteLabelValues(tenant)
		m.ConnectionsClusterByTenant.DeleteLabelValues(tenant)
		m.ChannelEvents.DeleteLabelValues(tenant)
		m.ChannelPresenceEvents.DeleteLabelValues(tenant)
		m.ChannelDBEvents.DeleteLabelValues(tenant)
		m.ChannelJoins.DeleteLabelValues(tenant)
		m.ChannelErrors.DeletePartialMatch(prometheus.Labels{"tenant": tenant})
		m.InputBytes.DeleteLabelValues(tenant)
		m.OutputBytes.DeleteLabelValues(tenant)
		m.TenantPayloadSize.DeletePartialMatch(prometheus.Labels{"tenant": tenant})
		delete(m.vacantSince, tenant)
		removed = append(removed, tenant)
	}
	return removed
}

func (m *Metrics) RecordInput(tenant string, size int) {
	m.InputBytes.WithLabelValues(tenant).Add(float64(size))
	m.GlobalInputBytes.Add(float64(size))
}

func (m *Metrics) RecordOutput(tenant string, size int) {
	m.OutputBytes.WithLabelValues(tenant).Add(float64(size))
	m.GlobalOutputBytes.Add(float64(size))
}

func (m *Metrics) RecordEvent(tenant string) {
	m.ChannelEvents.WithLabelValues(tenant).Inc()
	m.GlobalEvents.Inc()
}

func (m *Metrics) RecordJoin(tenant string) {
	m.ChannelJoins.WithLabelValues(tenant).Inc()
	m.GlobalJoins.Inc()
}

func (m *Metrics) RecordPresence(tenant string) {
	m.ChannelPresenceEvents.WithLabelValues(tenant).Inc()
	m.GlobalPresenceEvents.Inc()
}

func (m *Metrics) RecordDBEvent(tenant string) {
	m.ChannelDBEvents.WithLabelValues(tenant).Inc()
	m.GlobalDBEvents.Inc()
}

// RecordCDCStage exposes fixed-cardinality, node-local counters for locating a
// loss between logical decoding, durable cluster relay, RLS, and WebSocket
// enqueue. Callers must use one of the constant stage names in the server.
func (m *Metrics) RecordCDCStage(stage string, count int) {
	if count > 0 {
		m.CDCPipelineEvents.WithLabelValues(stage).Add(float64(count))
	}
}

// ObserveCDCDelivery records one batch a stream owner delivered and how long
// after its commit the batch's oldest change was delivered.
func (m *Metrics) ObserveCDCDelivery(latency time.Duration) {
	m.CDCDelivery.Observe(latency.Seconds())
}

// SetCDCStream publishes the health of a tenant's stream on its owner. Lag and
// pending age are only known while streaming; their series are removed while
// the owner reconnects, so they never show a stale healthy value.
func (m *Metrics) SetCDCStream(tenant string, streaming bool, lagBytes int64, behind time.Duration) {
	if !streaming {
		m.CDCStreaming.WithLabelValues(tenant).Set(0)
		m.CDCReplicationLag.DeleteLabelValues(tenant)
		m.CDCOldestPending.DeleteLabelValues(tenant)
		return
	}
	m.CDCStreaming.WithLabelValues(tenant).Set(1)
	m.CDCReplicationLag.WithLabelValues(tenant).Set(float64(lagBytes))
	m.CDCOldestPending.WithLabelValues(tenant).Set(behind.Seconds())
}

// ClearCDCStream removes a tenant's stream series: this node no longer owns,
// or tries to own, the stream.
func (m *Metrics) ClearCDCStream(tenant string) {
	m.CDCStreaming.DeleteLabelValues(tenant)
	m.CDCReplicationLag.DeleteLabelValues(tenant)
	m.CDCOldestPending.DeleteLabelValues(tenant)
}

func (m *Metrics) RecordError(tenant, code string) {
	m.ChannelErrors.WithLabelValues(tenant, code).Inc()
	m.GlobalErrors.WithLabelValues(code).Inc()
}

func (m *Metrics) ObservePayload(tenant, messageType string, size int) {
	m.PayloadSize.WithLabelValues(messageType).Observe(float64(size))
	m.TenantPayloadSize.WithLabelValues(tenant, messageType).Observe(float64(size))
}

// BillingSnapshots returns the tenant-level aggregate inputs consumed by the
// native Telemetry.Logger billing messages. Counter values are cumulative;
// the server logger computes completed-interval deltas.
func (m *Metrics) BillingSnapshots() ([]BillingSnapshot, error) {
	families, err := m.Registry.Gather()
	if err != nil {
		return nil, err
	}
	byTenant := map[string]*BillingSnapshot{}
	for _, family := range families {
		name := family.GetName()
		if name != "realtime_connections_connected" && name != "realtime_connections_connected_cluster" &&
			name != "realtime_channel_events" && name != "realtime_channel_presence_events" && name != "realtime_channel_db_events" {
			continue
		}
		for _, item := range family.GetMetric() {
			tenant := ""
			for _, label := range item.GetLabel() {
				if label.GetName() == "tenant" {
					tenant = label.GetValue()
					break
				}
			}
			if tenant == "" {
				continue
			}
			snapshot := byTenant[tenant]
			if snapshot == nil {
				snapshot = &BillingSnapshot{Tenant: tenant}
				byTenant[tenant] = snapshot
			}
			value := item.GetCounter().GetValue()
			if item.Gauge != nil {
				value = item.GetGauge().GetValue()
			}
			switch name {
			case "realtime_connections_connected":
				snapshot.Connected = value
			case "realtime_connections_connected_cluster":
				snapshot.ConnectedCluster = value
			case "realtime_channel_events":
				snapshot.Events = value
			case "realtime_channel_presence_events":
				snapshot.PresenceEvents = value
			case "realtime_channel_db_events":
				snapshot.DBEvents = value
			}
		}
	}
	result := make([]BillingSnapshot, 0, len(byTenant))
	for _, snapshot := range byTenant {
		result = append(result, *snapshot)
	}
	return result, nil
}
