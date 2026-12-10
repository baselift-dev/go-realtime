package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/supabase-community/go-realtime/internal/auth"
	"github.com/supabase-community/go-realtime/internal/store"
	"github.com/supabase-community/go-realtime/internal/tenant"
	"github.com/supabase-community/go-realtime/internal/tenantdb"
)

const operationLayout = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{{.Title}}</title><style>
body{font:15px system-ui,sans-serif;max-width:1120px;margin:0 auto;padding:24px;color:#17202a;background:#fafafa}
nav{display:flex;gap:16px;flex-wrap:wrap;margin-bottom:28px}a{color:#067647}h1{font-size:28px}h2{margin-top:28px}
table{border-collapse:collapse;width:100%;background:white}th,td{text-align:left;padding:9px;border-bottom:1px solid #ddd}
input,select,button{font:inherit;padding:7px;margin:3px}code,pre{background:#eee;padding:2px 4px}pre{white-space:pre-wrap;min-height:90px}
.card{background:white;border:1px solid #ddd;border-radius:8px;padding:16px;margin:12px 0}.ok{color:#067647}.warn{color:#b54708}
</style></head><body><nav><a href="/">Home</a><a href="/inspector">Inspector</a><a href="/status">Status</a><a href="/admin/tenants">Tenants</a><a href="/admin/feature-flags">Feature Flags</a><a href="/admin/dashboard">Dashboard</a></nav>{{template "content" .}}</body></html>`

func operationTemplate(content string) *template.Template {
	return template.Must(template.New("page").Parse(operationLayout + `{{define "content"}}` + content + `{{end}}`))
}

var homePageTemplate = operationTemplate(`<h1>Supabase Realtime: Multiplayer Edition</h1>
<h2>Listen to PostgreSQL changes in real-time over WebSockets</h2>
<h2>Presence and Broadcast for multiplayer features</h2>
<div class="card"><h3>Tools</h3><ul><li><a href="/inspector/new">Inspector</a></li><li><a href="/status">Status</a></li></ul></div>
<div class="card"><h3>Links</h3><ul><li><a href="https://supabase.com/docs/guides/realtime">Guides</a></li><li><a href="https://github.com/supabase/realtime">GitHub</a></li></ul></div>`)

var statusPageTemplate = operationTemplate(`<h1>Supabase Realtime: Multiplayer Edition</h1><h2>Cluster Status</h2>
<p>Understand the active Realtime nodes and their heartbeat freshness.</p>
<div class="card"><strong>Nodes:</strong> {{len .Nodes}} &nbsp; <strong>Local connections:</strong> {{.Connections}} &nbsp; <strong>Local channels:</strong> {{.Channels}} &nbsp; <strong>Uptime:</strong> {{.Uptime}}</div>
{{if .Error}}<p class="warn">Cluster status error: {{.Error}}</p>{{end}}
<table><thead><tr><th>Node</th><th>Region</th><th>Last heartbeat</th></tr></thead><tbody>{{range .Nodes}}<tr><td><code>{{.ID}}</code></td><td>{{.Region}}</td><td>{{.LastSeen}}</td></tr>{{end}}</tbody></table>`)

var tenantsPageTemplate = operationTemplate(`<h1>Supabase Realtime: Multiplayer Edition</h1><h2>Tenants</h2><p>Listing Supabase Realtime tenants.</p>
<form method="get"><input name="search" value="{{.Search}}" placeholder="tenant"><select name="order_by"><option value="inserted_at">inserted_at</option><option value="external_id">external_id</option><option value="name">name</option></select><select name="order"><option value="desc">desc</option><option value="asc">asc</option></select><input name="limit" type="number" min="1" max="500" value="{{.Limit}}"><button>Filter</button></form>
<table><thead><tr><th>External ID</th><th>Name</th><th>Max events/s</th><th>Max users</th><th>Max bytes/s</th></tr></thead><tbody>{{range .Tenants}}<tr><td><code>{{.ExternalID}}</code></td><td>{{.Name}}</td><td>{{.MaxEventsPerSecond}}</td><td>{{.MaxConcurrentUsers}}</td><td>{{.MaxBytesPerSecond}}</td></tr>{{else}}<tr><td colspan="5">No tenants</td></tr>{{end}}</tbody></table>`)

var featureFlagsPageTemplate = operationTemplate(`<h1>Feature Flags</h1><p>Global flags are persisted in the native-compatible control table. Tenant JSON overrides retain precedence in consumers that support a flag.</p>
<form method="post"><input type="hidden" name="csrf" value="{{.CSRF}}"><input type="hidden" name="action" value="create"><input name="name" required placeholder="New flag name"><button>Add</button></form>
<table><thead><tr><th>Name</th><th>Status</th><th>Actions</th></tr></thead><tbody>{{range .Flags}}<tr><td><code>{{.Name}}</code></td><td>{{if .Enabled}}<span class="ok">Enabled</span>{{else}}Disabled{{end}}</td><td>
<form method="post" style="display:inline"><input type="hidden" name="csrf" value="{{$.CSRF}}"><input type="hidden" name="action" value="toggle"><input type="hidden" name="name" value="{{.Name}}"><input type="hidden" name="enabled" value="{{not .Enabled}}"><button>Toggle</button></form>
<form method="post" style="display:inline"><input type="hidden" name="csrf" value="{{$.CSRF}}"><input type="hidden" name="action" value="delete"><input type="hidden" name="id" value="{{.ID}}"><button>Delete</button></form></td></tr>{{else}}<tr><td colspan="3">No feature flags</td></tr>{{end}}</tbody></table>`)

var diagnosticsPageTemplate = operationTemplate(`<h1>Realtime Dashboard</h1><p>This Go diagnostics page exposes equivalent operational outcomes without BEAM LiveDashboard internals.</p>
<div class="card"><div><strong>Go:</strong> {{.GoVersion}}</div><div><strong>Region:</strong> {{.Region}}</div><div><strong>Uptime:</strong> {{.Uptime}}</div><div><strong>Nodes:</strong> {{.Nodes}}</div><div><strong>Local connections:</strong> {{.Connections}}</div><div><strong>Local channels:</strong> {{.Channels}}</div><div><strong>Heap allocated:</strong> {{.Heap}}</div><div><strong>Goroutines:</strong> {{.Goroutines}}</div></div>
<p>Detailed counters are available from the authenticated <a href="/metrics">Prometheus metrics endpoint</a>.</p>`)

var sqlInspectorPageTemplate = operationTemplate(`<h1>SQL Inspector</h1><p>Read-only SELECT queries against the Realtime control database. Sensitive column values are masked. Results are capped at 1000 rows.</p>
<form method="post"><input type="hidden" name="csrf" value="{{.CSRF}}"><textarea name="sql" rows="8" style="width:100%" placeholder="SELECT ...">{{.SQL}}</textarea><br><button type="submit">Run Query</button></form>
{{if .Error}}<div class="card warn"><strong>Error:</strong> {{.Error}}</div>{{end}}
{{if .Ran}}<p><strong>{{len .Rows}}</strong> row(s) returned{{if eq (len .Rows) 1000}} <span class="warn">(results truncated at 1000)</span>{{end}}</p>
<div style="overflow:auto;max-height:500px"><table><thead><tr>{{range .Columns}}<th><code>{{.}}</code></th>{{end}}</tr></thead><tbody>{{range .Rows}}<tr>{{range .}}<td><code>{{.}}</code></td>{{end}}</tr>{{else}}<tr><td>Query returned 0 rows.</td></tr>{{end}}</tbody></table></div>{{end}}`)

var nodeInfoPageTemplate = operationTemplate(`<h1>Node Info</h1><p>Realtime-specific region and heartbeat information for every live Go node.</p>
<div class="card"><strong>Master Region:</strong> {{.MasterRegion}}<br><strong>Read Replica:</strong> {{.ReadReplica}}</div>
<table><thead><tr><th>Node</th><th>Region</th><th>Current</th><th>Last heartbeat</th></tr></thead><tbody>{{range .Nodes}}<tr><td><code>{{.ID}}</code></td><td>{{.Region}}</td><td>{{.Current}}</td><td>{{.LastSeen}}</td></tr>{{end}}</tbody></table>{{if .Error}}<p class="warn">{{.Error}}</p>{{end}}`)

var tenantInfoPageTemplate = operationTemplate(`<h1>Tenant Info</h1><form method="get"><input name="external_id" value="{{.ExternalID}}" placeholder="external_id"><button>Lookup</button></form>
{{if .Error}}<p class="warn">{{.Error}}</p>{{end}}{{if .Found}}<div class="card"><strong>external_id:</strong> {{.Tenant.ExternalID}}<br><strong>name:</strong> {{.Tenant.Name}}<br><strong>suspend:</strong> {{.Tenant.Suspend}}<br><strong>private_only:</strong> {{.Tenant.PrivateOnly}}<br><strong>presence_enabled:</strong> {{.Tenant.PresenceEnabled}}<br><strong>max_concurrent_users:</strong> {{.Tenant.MaxConcurrentUsers}}<br><strong>max_events_per_second:</strong> {{.Tenant.MaxEventsPerSecond}}<br><strong>max_payload_size_in_kb:</strong> {{.Tenant.MaxPayloadSizeInKB}}<br><strong>migrations_ran:</strong> {{.Tenant.MigrationsRan}}</div>
<div class="card"><strong>connected:</strong> {{.Connected}}<br><strong>database connected:</strong> {{.DBConnected}}<br><strong>replication connected:</strong> {{.ReplicationConnected}}<br><strong>migrations ready:</strong> {{.MigrationsReady}}</div><h2>Extensions (secrets masked)</h2><pre>{{.Extensions}}</pre>{{end}}`)

var tenantMigrationsPageTemplate = operationTemplate(`<h1>Tenant Migrations</h1><form method="get"><input name="external_id" value="{{.ExternalID}}" placeholder="external_id"><button>Inspect</button></form>
{{if .Error}}<p class="warn">{{.Error}}</p>{{end}}{{if .Found}}<div class="card"><strong>Control-plane count:</strong> {{.Applied}}<br><strong>Pinned baseline:</strong> {{.Expected}}<br><strong>Schema ready:</strong> {{.Ready}}</div><p>This page is inspect-only. Apply migrations through the tenant Admin update workflow after rehearsing against a database clone.</p>{{end}}`)

var processDumpPageTemplate = operationTemplate(`<h1>Process Dump</h1><p>Authenticated Go goroutine profile. This replaces the BEAM process-tree dump with Go runtime evidence.</p><pre>{{.Dump}}</pre>`)

var inspectorPageTemplate = operationTemplate(`<h1>Realtime Inspector</h1><p>Connect to Supabase Realtime and inspect Phoenix V2 frames.</p>
<div class="card"><label>Host <input id="host" size="35" placeholder="http://tenant.localhost:14000"></label><label>Channel <input id="channel" value="room_a"></label><br><label>API key <input id="token" size="70"></label><br><label>User bearer JWT <input id="bearer" size="70"></label><br><label><input id="presence" type="checkbox"> Presence</label><label><input id="database" type="checkbox"> Database changes</label><label><input id="private" type="checkbox"> Private</label><br><label>Schema <input id="schema" value="public"></label><label>Table <input id="table" value="*"></label><label>Filter <input id="filter"></label><button id="connect">Connect</button></div>
<div class="card"><label>Event <input id="event" value="test"></label><label>Payload <input id="payload" size="45" value='{"some":"data"}'></label><button id="send" disabled>Send</button></div><pre id="log"></pre>
<script>(()=>{let ws,ref=0,topic='';const q=id=>document.getElementById(id),log=x=>q('log').textContent+=x+'\n';q('host').value=q('host').value||location.origin;
q('connect').onclick=()=>{let h=q('host').value.replace(/^http/,'ws').replace(/\/$/,'');topic='realtime:'+q('channel').value;const key=encodeURIComponent(q('token').value);ws=new WebSocket(h+'/socket/websocket?vsn=2.0.0&apikey='+key);ws.onmessage=e=>log('< '+e.data);ws.onerror=()=>log('WebSocket error');ws.onclose=e=>log('Closed '+e.code);ws.onopen=()=>{const changes=q('database').checked?[{event:'*',schema:q('schema').value,table:q('table').value,filter:q('filter').value}]:[];const p={config:{private:q('private').checked,broadcast:{ack:true,self:true},presence:{enabled:q('presence').checked,key:'inspector'},postgres_changes:changes},access_token:q('bearer').value||q('token').value};ws.send(JSON.stringify(['1',String(++ref),topic,'phx_join',p]));q('send').disabled=false;};};
q('send').onclick=()=>{if(!ws)return;let payload;try{payload=JSON.parse(q('payload').value)}catch(e){log('Invalid JSON payload');return}ws.send(JSON.stringify(['1',String(++ref),topic,'broadcast',{type:'broadcast',event:q('event').value,payload}]));};})();</script>`)

type operationBase struct{ Title string }

type statusNode struct {
	ID       string
	Region   string
	LastSeen string
	Current  bool
}

type statusPageData struct {
	Title       string
	Nodes       []statusNode
	Connections int
	Channels    int
	Uptime      string
	Error       string
}

func setOperationHeaders(w http.ResponseWriter) {
	w.Header().Set("content-type", "text/html; charset=utf-8")
	w.Header().Set("x-content-type-options", "nosniff")
	w.Header().Set("referrer-policy", "no-referrer")
	w.Header().Set("content-security-policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src * ws: wss:")
}

func executeOperationPage(w http.ResponseWriter, tmpl *template.Template, data any) {
	setOperationHeaders(w)
	_ = tmpl.Execute(w, data)
}

func (s *Server) homePage(w http.ResponseWriter, _ *http.Request) {
	executeOperationPage(w, homePageTemplate, operationBase{Title: "Home - Supabase Realtime"})
}

func (s *Server) inspectorPage(w http.ResponseWriter, _ *http.Request) {
	executeOperationPage(w, inspectorPageTemplate, operationBase{Title: "Inspector - Supabase Realtime"})
}

func (s *Server) statusPage(w http.ResponseWriter, r *http.Request) {
	connections, channels := s.hub.Counts()
	data := statusPageData{Title: "Realtime Status", Connections: connections, Channels: channels, Uptime: time.Since(s.started).Round(time.Second).String()}
	if s.cluster == nil {
		data.Nodes = []statusNode{{ID: "local", Region: s.cfg.Region, LastSeen: time.Now().UTC().Format(time.RFC3339)}}
	} else {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		nodes, err := s.cluster.Nodes(ctx)
		if err != nil {
			data.Error = err.Error()
		}
		for _, node := range nodes {
			data.Nodes = append(data.Nodes, statusNode{ID: node.ID, Region: node.Region, LastSeen: node.LastSeen.UTC().Format(time.RFC3339)})
		}
	}
	executeOperationPage(w, statusPageTemplate, data)
}

func (s *Server) dashboardAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("cache-control", "no-store")
		if s.cfg.DashboardAuth == "zta" {
			err := s.zta.Authenticate(r.Context(), r.Header.Get("cf-access-jwt-assertion"))
			if errors.Is(err, auth.ErrCloudflareAccessDenied) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			next(w, r)
			return
		}
		user, password, ok := r.BasicAuth()
		validUser := subtle.ConstantTimeCompare([]byte(user), []byte(s.cfg.DashboardUser)) == 1
		validPassword := subtle.ConstantTimeCompare([]byte(password), []byte(s.cfg.DashboardPassword)) == 1
		if !ok || !validUser || !validPassword {
			w.Header().Set("www-authenticate", `Basic realm="Supabase Realtime"`)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

type tenantsPageData struct {
	Title   string
	Tenants []tenant.Tenant
	Search  string
	Limit   int
}

func (s *Server) dashboardTenants(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.List(r.Context())
	if err != nil {
		http.Error(w, "Unable to list tenants", http.StatusInternalServerError)
		return
	}
	search := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("search")))
	filtered := items[:0]
	for _, item := range items {
		if search == "" || strings.Contains(strings.ToLower(item.ExternalID), search) || strings.Contains(strings.ToLower(item.Name), search) {
			filtered = append(filtered, item.Public())
		}
	}
	orderBy, order := r.URL.Query().Get("order_by"), r.URL.Query().Get("order")
	sort.SliceStable(filtered, func(i, j int) bool {
		var comparison int
		switch orderBy {
		case "external_id":
			comparison = strings.Compare(filtered[i].ExternalID, filtered[j].ExternalID)
		case "name":
			comparison = strings.Compare(filtered[i].Name, filtered[j].Name)
		default:
			comparison = filtered[i].InsertedAt.Compare(filtered[j].InsertedAt)
		}
		if order == "asc" {
			return comparison < 0
		}
		return comparison > 0
	})
	limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || limit < 1 {
		limit = 10
	}
	if limit > 500 {
		limit = 500
	}
	if len(filtered) > limit {
		filtered = filtered[:limit]
	}
	executeOperationPage(w, tenantsPageTemplate, tenantsPageData{Title: "Tenants - Supabase Realtime", Tenants: filtered, Search: search, Limit: limit})
}

type featureFlagsPageData struct {
	Title string
	Flags []store.FeatureFlag
	CSRF  string
}

func (s *Server) dashboardFeatureFlags(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		if err := r.ParseForm(); err != nil || !hmac.Equal([]byte(r.FormValue("csrf")), []byte(s.dashboardCSRF())) {
			http.Error(w, "Invalid CSRF token", http.StatusForbidden)
			return
		}
		var err error
		switch r.FormValue("action") {
		case "create":
			_, err = s.upsertControlFeatureFlag(r.Context(), r.FormValue("name"), false)
		case "toggle":
			var enabled bool
			enabled, err = strconv.ParseBool(r.FormValue("enabled"))
			if err == nil {
				_, err = s.upsertControlFeatureFlag(r.Context(), r.FormValue("name"), enabled)
			}
		case "delete":
			err = s.deleteControlFeatureFlag(r.Context(), r.FormValue("id"))
		default:
			http.Error(w, "Unknown action", http.StatusBadRequest)
			return
		}
		if err != nil {
			http.Error(w, "Feature flag update failed", http.StatusUnprocessableEntity)
			return
		}
		http.Redirect(w, r, "/admin/feature-flags", http.StatusSeeOther)
		return
	}
	flags, err := s.store.ListFeatureFlags(r.Context())
	if err != nil {
		http.Error(w, "Unable to list feature flags", http.StatusInternalServerError)
		return
	}
	executeOperationPage(w, featureFlagsPageTemplate, featureFlagsPageData{Title: "Feature Flags", Flags: flags, CSRF: s.dashboardCSRF()})
}

func (s *Server) dashboardCSRF() string {
	mac := hmac.New(sha256.New, []byte(s.cfg.APIJWTSecrets[0]))
	_, _ = mac.Write([]byte("go-realtime-dashboard-csrf-v1"))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

type diagnosticsPageData struct {
	Title       string
	GoVersion   string
	Region      string
	Uptime      string
	Nodes       int
	Connections int
	Channels    int
	Heap        string
	Goroutines  int
}

type sqlInspectorPageData struct {
	Title   string
	CSRF    string
	SQL     string
	Columns []string
	Rows    [][]string
	Error   string
	Ran     bool
}

type nodeInfoPageData struct {
	Title        string
	MasterRegion string
	ReadReplica  string
	Nodes        []statusNode
	Error        string
}

type tenantInfoPageData struct {
	Title                string
	ExternalID           string
	Tenant               tenant.Tenant
	Found                bool
	Connected            int
	DBConnected          bool
	ReplicationConnected bool
	MigrationsReady      bool
	Extensions           string
	Error                string
}

type tenantMigrationsPageData struct {
	Title      string
	ExternalID string
	Applied    int
	Expected   int
	Ready      bool
	Found      bool
	Error      string
}

type processDumpPageData struct {
	Title string
	Dump  string
}

var sqlSensitivePatterns = []string{"password", "passwd", "secret", "token", "jwt", "key", "credential", "private", "salt", "hash"}

func (s *Server) dashboardSQLInspector(w http.ResponseWriter, r *http.Request) {
	data := sqlInspectorPageData{Title: "SQL Inspector - Realtime Dashboard", CSRF: s.dashboardCSRF()}
	if r.Method == http.MethodPost {
		data.Ran = true
		if err := r.ParseForm(); err != nil || !hmac.Equal([]byte(r.FormValue("csrf")), []byte(data.CSRF)) {
			http.Error(w, "Invalid CSRF token", http.StatusForbidden)
			return
		}
		data.SQL = strings.TrimSpace(r.FormValue("sql"))
		query, err := validateReadOnlySQL(data.SQL)
		if err != nil {
			data.Error = err.Error()
		} else {
			queryCtx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
			result, queryErr := s.store.ReadOnlyQuery(queryCtx, query, 1000)
			cancel()
			if queryErr != nil {
				data.Error = queryErr.Error()
			} else {
				data.Columns = result.Columns
				data.Rows = formatSQLInspectorRows(result)
			}
		}
	}
	executeOperationPage(w, sqlInspectorPageTemplate, data)
}

func validateReadOnlySQL(query string) (string, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		return "", fmt.Errorf("Query cannot be empty")
	}
	normalized := strings.ToLower(query)
	if !strings.HasPrefix(normalized, "select") && !strings.HasPrefix(normalized, "with") {
		return "", fmt.Errorf("Only SELECT queries are allowed (may start with WITH for CTEs)")
	}
	return strings.TrimSpace(strings.TrimSuffix(query, ";")), nil
}

func formatSQLInspectorRows(result store.QueryResult) [][]string {
	sensitive := make([]bool, len(result.Columns))
	for i, column := range result.Columns {
		lower := strings.ToLower(column)
		for _, pattern := range sqlSensitivePatterns {
			if strings.Contains(lower, pattern) {
				sensitive[i] = true
				break
			}
		}
	}
	rows := make([][]string, 0, len(result.Rows))
	for _, source := range result.Rows {
		row := make([]string, len(source))
		for i, value := range source {
			if i < len(sensitive) && sensitive[i] {
				row[i] = "***"
			} else {
				row[i] = formatSQLCell(value)
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func formatSQLCell(value any) string {
	switch value := value.(type) {
	case nil:
		return "NULL"
	case time.Time:
		return value.String()
	case []byte:
		if utf8.Valid(value) {
			return string(value)
		}
		return hex.EncodeToString(value)
	case map[string]any, []any:
		raw, err := json.Marshal(value)
		if err == nil {
			return string(raw)
		}
	}
	return fmt.Sprint(value)
}

func (s *Server) dashboardDiagnostics(w http.ResponseWriter, r *http.Request) {
	switch r.PathValue("page") {
	case "node_info":
		s.dashboardNodeInfo(w, r)
		return
	case "tenant_info":
		s.dashboardTenantInfo(w, r)
		return
	case "tenant_migrations":
		s.dashboardTenantMigrations(w, r)
		return
	case "route_name":
		var dump strings.Builder
		if profile := pprof.Lookup("goroutine"); profile != nil {
			_ = profile.WriteTo(&dump, 1)
		}
		executeOperationPage(w, processDumpPageTemplate, processDumpPageData{Title: "Process Dump - Realtime Dashboard", Dump: dump.String()})
		return
	}
	connections, channels := s.hub.Counts()
	nodeCount := 1
	if s.cluster != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if nodes, err := s.cluster.Nodes(ctx); err == nil {
			nodeCount = len(nodes)
		}
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	data := diagnosticsPageData{Title: "Realtime Dashboard", GoVersion: runtime.Version(), Region: s.cfg.Region, Uptime: time.Since(s.started).Round(time.Second).String(), Nodes: nodeCount, Connections: connections, Channels: channels, Heap: fmt.Sprintf("%.1f MiB", float64(mem.HeapAlloc)/(1024*1024)), Goroutines: runtime.NumGoroutine()}
	executeOperationPage(w, diagnosticsPageTemplate, data)
}

func (s *Server) dashboardNodeInfo(w http.ResponseWriter, r *http.Request) {
	masterRegion := s.cfg.DBMasterRegion
	if masterRegion == "" {
		masterRegion = s.cfg.Region
	}
	readReplica := "not set"
	if parsed, err := url.Parse(s.cfg.DatabaseReplicaURL); err == nil && parsed.Hostname() != "" {
		readReplica = parsed.Hostname()
	}
	data := nodeInfoPageData{Title: "Node Info - Realtime Dashboard", MasterRegion: masterRegion, ReadReplica: readReplica}
	current := "local"
	if s.cluster == nil {
		data.Nodes = []statusNode{{ID: current, Region: s.cfg.Region, Current: true, LastSeen: time.Now().UTC().Format(time.RFC3339)}}
	} else {
		current = s.cluster.NodeID()
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		nodes, err := s.cluster.Nodes(ctx)
		cancel()
		if err != nil {
			data.Error = err.Error()
		}
		for _, node := range nodes {
			data.Nodes = append(data.Nodes, statusNode{ID: node.ID, Region: node.Region, Current: node.ID == current, LastSeen: node.LastSeen.UTC().Format(time.RFC3339)})
		}
	}
	executeOperationPage(w, nodeInfoPageTemplate, data)
}

func (s *Server) dashboardTenantInfo(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("external_id"))
	data := tenantInfoPageData{Title: "Tenant Info - Realtime Dashboard", ExternalID: id}
	if id == "" {
		executeOperationPage(w, tenantInfoPageTemplate, data)
		return
	}
	t, err := s.store.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		data.Error = "Tenant not found"
		executeOperationPage(w, tenantInfoPageTemplate, data)
		return
	}
	if err != nil {
		data.Error = err.Error()
		executeOperationPage(w, tenantInfoPageTemplate, data)
		return
	}
	data.Found, data.Tenant = true, t
	data.Connected = s.tenantConnectionCount(id)
	data.DBConnected = s.tenantDB.Connected(r.Context(), id)
	data.ReplicationConnected = s.cdc.Connected(id)
	if s.cluster != nil {
		clusterCtx, clusterCancel := context.WithTimeout(r.Context(), 2*time.Second)
		if counts, countErr := s.cluster.ConnectionCounts(clusterCtx); countErr == nil {
			data.Connected = counts[id]
		}
		if connected, cdcErr := s.cluster.CDCConnected(clusterCtx, id); cdcErr == nil {
			data.ReplicationConnected = connected
		}
		clusterCancel()
	}
	data.DBConnected = data.DBConnected || data.ReplicationConnected
	readyCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	data.MigrationsReady, err = s.tenantDB.MigrationsReady(readyCtx, t)
	cancel()
	if err != nil {
		data.Error = err.Error()
	}
	extensions := make([]tenant.Extension, len(t.Extensions))
	for i, extension := range t.Extensions {
		extensions[i] = extension
		extensions[i].Settings = make(map[string]any, len(extension.Settings))
		for key, value := range extension.Settings {
			if key == "db_password" || key == "db_pass_realtime" {
				extensions[i].Settings[key] = "***"
			} else {
				extensions[i].Settings[key] = value
			}
		}
	}
	raw, _ := json.MarshalIndent(extensions, "", "  ")
	data.Extensions = string(raw)
	executeOperationPage(w, tenantInfoPageTemplate, data)
}

func (s *Server) dashboardTenantMigrations(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("external_id"))
	data := tenantMigrationsPageData{Title: "Tenant Migrations - Realtime Dashboard", ExternalID: id, Expected: tenantdb.NativeMigrationCount()}
	if id == "" {
		executeOperationPage(w, tenantMigrationsPageTemplate, data)
		return
	}
	t, err := s.store.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		data.Error = "Tenant not found"
		executeOperationPage(w, tenantMigrationsPageTemplate, data)
		return
	}
	if err != nil {
		data.Error = err.Error()
		executeOperationPage(w, tenantMigrationsPageTemplate, data)
		return
	}
	data.Found, data.Applied = true, t.MigrationsRan
	if s.featureFlagEnabled(r.Context(), t, "use_supabase_realtime_admin") {
		data.Expected++
	}
	readyCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	data.Ready, err = s.tenantDB.MigrationsReady(readyCtx, t)
	cancel()
	if err != nil {
		data.Error = err.Error()
	}
	executeOperationPage(w, tenantMigrationsPageTemplate, data)
}

func (s *Server) dashboardRedirect(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/admin/dashboard/home", http.StatusFound)
}
