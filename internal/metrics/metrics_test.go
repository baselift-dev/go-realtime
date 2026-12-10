package metrics

import (
	"strings"
	"testing"
	"time"
)

func TestNativeCoreMetricNamesAndLabels(t *testing.T) {
	m := New("local")
	m.ConnectionOpened("tenant-one")
	m.RecordInput("tenant-one", 10)
	m.RecordOutput("tenant-one", 20)
	m.RecordEvent("tenant-one")
	m.RecordJoin("tenant-one")
	m.RecordPresence("tenant-one")
	m.RecordDBEvent("tenant-one")
	m.RecordCDCStage("replication_decoded", 2)
	m.RecordError("tenant-one", "TestError")
	m.ObservePayload("tenant-one", "broadcast", 512)
	m.SetClusterConnections(map[string]int{"tenant-one": 2})

	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"realtime_connections_connected":                false,
		"realtime_connections_connected_cluster":        false,
		"realtime_connections_global_connected":         false,
		"realtime_connections_global_connected_cluster": false,
		"realtime_tenants_connected":                    false,
		"realtime_channel_events":                       false,
		"realtime_channel_presence_events":              false,
		"realtime_channel_db_events":                    false,
		"realtime_channel_joins":                        false,
		"realtime_channel_input_bytes":                  false,
		"realtime_channel_output_bytes":                 false,
		"realtime_channel_error":                        false,
		"realtime_channel_global_events":                false,
		"realtime_channel_global_presence_events":       false,
		"realtime_channel_global_db_events":             false,
		"realtime_channel_global_joins":                 false,
		"realtime_channel_global_input_bytes":           false,
		"realtime_channel_global_output_bytes":          false,
		"realtime_channel_global_error":                 false,
		"realtime_cdc_pipeline_events_total":            false,
		"realtime_payload_size":                         false,
		"realtime_tenants_payload_size":                 false,
	}
	for _, family := range families {
		if _, ok := want[family.GetName()]; ok {
			want[family.GetName()] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Errorf("metric family %s was not gathered", name)
		}
	}
}

func TestCDCPipelineStagesArePreinitialized(t *testing.T) {
	m := New("local")
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"authorization_error": false, "enqueue_failed": false, "rate_limited": false,
		"relay_persist_error": false, "relay_persisted": false, "relay_received": false,
		"replication_decoded": false, "rls_hidden": false, "rls_recovered": false,
		"rls_retried": false, "rls_visible": false, "stream_reset": false, "subscriber_enqueued": false,
		"subscriber_prefiltered": false, "subscriber_received": false,
	}
	for _, family := range families {
		if family.GetName() != "realtime_cdc_pipeline_events_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "stage" {
					if _, ok := want[label.GetValue()]; !ok {
						t.Fatalf("unexpected CDC stage %q", label.GetValue())
					}
					want[label.GetValue()] = true
				}
			}
		}
	}
	for stage, found := range want {
		if !found {
			t.Errorf("CDC stage %q was not preinitialized", stage)
		}
	}
}

func TestCleanupVacantPrunesOnlyTenantSeries(t *testing.T) {
	m := New("local")
	m.ConnectionOpened("tenant-one")
	m.RecordEvent("tenant-one")
	m.RecordError("tenant-one", "test")
	m.ObservePayload("tenant-one", "broadcast", 10)
	m.ConnectionClosed("tenant-one")
	removed := m.CleanupVacant(time.Now().Add(time.Minute))
	if len(removed) != 1 || removed[0] != "tenant-one" {
		t.Fatalf("removed=%v", removed)
	}
	tenantScope, err := m.EncodeScope(true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(tenantScope), `tenant="tenant-one"`) {
		t.Fatalf("vacant tenant label remains:\n%s", tenantScope)
	}
	globalScope, err := m.EncodeScope(false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(globalScope), "realtime_channel_global_events") {
		t.Fatal("global counters were removed with tenant labels")
	}
}

func TestCleanupVacantRetainsClusterConnectedTenant(t *testing.T) {
	m := New("local")
	m.ConnectionOpened("tenant-one")
	m.RecordEvent("tenant-one")
	m.ConnectionClosed("tenant-one")
	m.SetClusterConnections(map[string]int{"tenant-one": 1})
	if removed := m.CleanupVacant(time.Now().Add(time.Minute)); len(removed) != 0 {
		t.Fatalf("cluster-connected tenant was pruned: %v", removed)
	}
}

func TestEncodeScopeSeparatesTenantAndGlobalFamilies(t *testing.T) {
	m := New("local")
	m.ConnectionOpened("tenant-one")
	m.RecordEvent("tenant-one")
	global, err := m.EncodeScope(false)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := m.EncodeScope(true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(global), `tenant="tenant-one"`) || !strings.Contains(string(global), "realtime_channel_global_events") {
		t.Fatalf("unexpected global scope:\n%s", global)
	}
	if !strings.Contains(string(tenant), `tenant="tenant-one"`) || strings.Contains(string(tenant), "realtime_channel_global_events") {
		t.Fatalf("unexpected tenant scope:\n%s", tenant)
	}
}

func TestBillingSnapshotsUseTenantAggregates(t *testing.T) {
	m := New("local")
	m.ConnectionOpened("tenant-one")
	m.SetClusterConnections(map[string]int{"tenant-one": 3})
	m.RecordEvent("tenant-one")
	m.RecordEvent("tenant-one")
	m.RecordPresence("tenant-one")
	m.RecordDBEvent("tenant-one")
	snapshots, err := m.BillingSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 1 {
		t.Fatalf("snapshots=%#v", snapshots)
	}
	got := snapshots[0]
	if got.Tenant != "tenant-one" || got.Connected != 1 || got.ConnectedCluster != 3 || got.Events != 2 || got.PresenceEvents != 1 || got.DBEvents != 1 {
		t.Fatalf("snapshot=%#v", got)
	}
}

func TestCDCStreamSeriesFollowTheStream(t *testing.T) {
	m := New("local")
	value := func(name string) (float64, bool) {
		t.Helper()
		families, err := m.Registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, family := range families {
			if family.GetName() != name {
				continue
			}
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "tenant" && label.GetValue() == "tenant-one" {
						return metric.GetGauge().GetValue(), true
					}
				}
			}
		}
		return 0, false
	}
	m.SetCDCStream("tenant-one", true, 2048, 1500*time.Millisecond)
	if v, ok := value("realtime_cdc_streaming"); !ok || v != 1 {
		t.Fatalf("streaming = %v, %v", v, ok)
	}
	if v, ok := value("realtime_cdc_replication_lag_bytes"); !ok || v != 2048 {
		t.Fatalf("lag = %v, %v", v, ok)
	}
	if v, ok := value("realtime_cdc_oldest_pending_seconds"); !ok || v != 1.5 {
		t.Fatalf("oldest pending = %v, %v", v, ok)
	}
	// Reconnecting: the stream is reported down and the stale lag disappears.
	m.SetCDCStream("tenant-one", false, 0, 0)
	if v, ok := value("realtime_cdc_streaming"); !ok || v != 0 {
		t.Fatalf("streaming while reconnecting = %v, %v", v, ok)
	}
	if _, ok := value("realtime_cdc_replication_lag_bytes"); ok {
		t.Fatal("lag series kept while reconnecting")
	}
	m.ClearCDCStream("tenant-one")
	if _, ok := value("realtime_cdc_streaming"); ok {
		t.Fatal("streaming series kept after the stream stopped")
	}
}
