package config

import (
	"net/url"
	"testing"
	"time"
)

func TestJWTClaimValidators(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("JWT_CLAIM_VALIDATORS", `{"aud":"project","tier":2}`)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.JWTClaimValidators["aud"] != "project" || cfg.JWTClaimValidators["tier"] != float64(2) {
		t.Fatalf("unexpected validators: %#v", cfg.JWTClaimValidators)
	}
}

func TestInvalidJWTClaimValidatorsFailStartup(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("JWT_CLAIM_VALIDATORS", `[]`)
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid validator configuration to fail")
	}
}

func TestNullJWTClaimValidatorsFailStartup(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("JWT_CLAIM_VALIDATORS", `null`)
	if _, err := Load(); err == nil {
		t.Fatal("expected null validator configuration to fail")
	}
}

func TestDashboardConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("DASHBOARD_AUTH", "basic_auth")
	t.Setenv("DASHBOARD_USER", "operator")
	t.Setenv("DASHBOARD_PASSWORD", "secret")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DashboardUser != "operator" || cfg.DashboardPassword != "secret" {
		t.Fatalf("unexpected dashboard credentials: %#v", cfg)
	}
}

func TestInvalidDashboardAuthFailsStartup(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("DASHBOARD_AUTH", "none")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid dashboard authentication mode to fail")
	}
}

func TestZTADashboardRequiresCloudflareTeamDomain(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("DASHBOARD_AUTH", "zta")
	if _, err := Load(); err == nil {
		t.Fatal("expected missing CF_TEAM_DOMAIN to fail")
	}
	t.Setenv("CF_TEAM_DOMAIN", "supabase-test")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.CloudflareTeamDomain != "supabase-test" {
		t.Fatalf("team domain = %q", cfg.CloudflareTeamDomain)
	}
}

func TestControlDatabaseURLNativeSSLAndEscaping(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("DB_HOST", "2001:db8::1")
	t.Setenv("DB_PORT", "6543")
	t.Setenv("DB_USER", "user@tenant")
	t.Setenv("DB_PASSWORD", "p@ss:/word")
	t.Setenv("DB_NAME", "control")
	t.Setenv("DB_SSL", "true")
	t.Setenv("DB_SSLMODE", "")
	t.Setenv("DB_SSL_CA_CERT", "/certs/root ca.pem")
	u, err := url.Parse(controlDatabaseURL())
	if err != nil {
		t.Fatal(err)
	}
	password, _ := u.User.Password()
	if u.Hostname() != "2001:db8::1" || u.Port() != "6543" || u.User.Username() != "user@tenant" || password != "p@ss:/word" || u.Path != "/control" {
		t.Fatalf("unexpected database URL: %s", u.String())
	}
	if u.Query().Get("sslmode") != "verify-full" || u.Query().Get("sslrootcert") != "/certs/root ca.pem" {
		t.Fatalf("unexpected TLS query: %s", u.RawQuery)
	}
}

func TestAfterConnectQueryConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("DB_AFTER_CONNECT_QUERY", "SET statement_timeout='5s'")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DBAfterConnectQuery != "SET statement_timeout='5s'" {
		t.Fatalf("after-connect query = %q", cfg.DBAfterConnectQuery)
	}
}

func TestControlDatabaseIPVersionConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("DB_IP_VERSION", "ipv4")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DBIPVersion != "ipv4" {
		t.Fatalf("IP version = %q", cfg.DBIPVersion)
	}
	t.Setenv("DB_IP_VERSION", "inet")
	if _, err = Load(); err == nil {
		t.Fatal("expected invalid DB_IP_VERSION to fail")
	}
}

func TestControlDatabaseMainReplicaRouting(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://user:secret@primary.internal:6543/control?sslmode=require")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("REGION", "region-b")
	t.Setenv("DB_MASTER_REGION", "region-a")
	t.Setenv("DB_REPLICA_HOST", "replica.internal")
	t.Setenv("DB_POOL_SIZE", "7")
	t.Setenv("DB_REPLICA_POOL_SIZE", "3")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(cfg.DatabaseReplicaURL)
	if err != nil {
		t.Fatal(err)
	}
	if u.Hostname() != "replica.internal" || u.Port() != "6543" || u.Path != "/control" || u.Query().Get("sslmode") != "require" {
		t.Fatalf("unexpected replica URL: %s", cfg.DatabaseReplicaURL)
	}
	if cfg.DBPoolSize != 7 || cfg.DBReplicaPoolSize != 3 || cfg.DBMasterRegion != "region-a" {
		t.Fatalf("unexpected replica configuration: %#v", cfg)
	}
}

func TestControlDatabaseReplicaDisabledInMasterRegion(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://user:secret@primary.internal/control")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("REGION", "region-a")
	t.Setenv("DB_MASTER_REGION", "region-a")
	t.Setenv("DB_REPLICA_HOST", "replica.internal")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DatabaseReplicaURL != "" {
		t.Fatalf("master region must use primary, got %q", cfg.DatabaseReplicaURL)
	}
}

func TestControlDatabaseLegacyRegionalReplicaRouting(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://user:secret@primary.internal/control")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("AWS_EXECUTION_ENV", "AWS_ECS_FARGATE")
	t.Setenv("REGION", "us-west-2")
	t.Setenv("DB_MASTER_REGION", "us-east-1")
	t.Setenv("DB_REPLICA_HOST", "")
	t.Setenv("DB_HOST_REPLICA_SJC", "sjc-replica.internal")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(cfg.DatabaseReplicaURL)
	if err != nil {
		t.Fatal(err)
	}
	if u.Hostname() != "sjc-replica.internal" || u.Port() != "5432" {
		t.Fatalf("unexpected legacy regional replica URL: %s", cfg.DatabaseReplicaURL)
	}
}

func TestControlDatabasePoolSizesMustBePositive(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("DB_POOL_SIZE", "0")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid DB_POOL_SIZE to fail")
	}
}

func TestRPCTimeoutConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("RPC_TIMEOUT", "1234")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RPCTimeout != 1234*time.Millisecond {
		t.Fatalf("RPC timeout = %s", cfg.RPCTimeout)
	}
	t.Setenv("RPC_TIMEOUT", "0")
	if _, err = Load(); err == nil {
		t.Fatal("expected invalid RPC_TIMEOUT to fail")
	}
}

func TestRegionMappingConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("REGION_MAPPING", `{"eu-central-1":"eu-west-2"}`)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RegionMapping["eu-central-1"] != "eu-west-2" {
		t.Fatalf("region mapping = %#v", cfg.RegionMapping)
	}
	for _, invalid := range []string{`[]`, `{"region":1}`, ``} {
		t.Setenv("REGION_MAPPING", invalid)
		if _, err = Load(); err == nil {
			t.Fatalf("expected invalid REGION_MAPPING %q to fail", invalid)
		}
	}
}

func TestRebalanceIntervalConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("REBALANCE_CHECK_INTERVAL_IN_MS", "4321")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RebalanceCheckInterval != 4321*time.Millisecond {
		t.Fatalf("rebalance interval = %s", cfg.RebalanceCheckInterval)
	}
	t.Setenv("REBALANCE_CHECK_INTERVAL_IN_MS", "0")
	if _, err = Load(); err == nil {
		t.Fatal("expected invalid rebalance interval to fail")
	}
}

func TestLogflareConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("LOGS_ENGINE", "logflare")
	t.Setenv("LOGFLARE_LOGGER_BACKEND_URL", "http://logger.example/base/")
	if _, err := Load(); err == nil {
		t.Fatal("expected missing Logflare credentials to fail")
	}
	t.Setenv("LOGFLARE_API_KEY", "api-key")
	t.Setenv("LOGFLARE_SOURCE_ID", "source-id")
	t.Setenv("LOG_LEVEL", "warning")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LogflareLoggerBackendURL != "http://logger.example/base" || cfg.LogLevel != "warning" {
		t.Fatalf("unexpected Logflare configuration: %#v", cfg)
	}
	t.Setenv("LOGFLARE_LOGGER_BACKEND_URL", "not-a-url")
	if _, err := Load(); err == nil {
		t.Fatal("expected an invalid Logflare URL to fail")
	}
}

func TestHTTPBoundsConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("MAX_HEADER_LENGTH", "8192")
	t.Setenv("MAX_CONNECTIONS", "321")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxHeaderBytes != 8192 || cfg.MaxConnections != 321 {
		t.Fatalf("unexpected HTTP bounds: headers=%d connections=%d", cfg.MaxHeaderBytes, cfg.MaxConnections)
	}
}

func TestMetricsPusherConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example")
	t.Setenv("API_JWT_SECRET", "admin")
	t.Setenv("METRICS_JWT_SECRET", "metrics")
	t.Setenv("METRICS_PUSHER_ENABLED", "true")
	t.Setenv("METRICS_PUSHER_URL", "https://metrics.example.test/push")
	t.Setenv("METRICS_PUSHER_USER", "sender")
	t.Setenv("METRICS_PUSHER_AUTH", "secret")
	t.Setenv("METRICS_PUSHER_COMPRESS", "false")
	t.Setenv("METRICS_PUSHER_EXTRA_LABELS", "cluster=local, role = realtime ")
	t.Setenv("METRICS_PUSHER_INTERVAL_MS", "250")
	t.Setenv("METRICS_PUSHER_TIMEOUT_MS", "125")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.MetricsPusherEnabled || cfg.MetricsPusherURL != "https://metrics.example.test/push" || cfg.MetricsPusherUser != "sender" || cfg.MetricsPusherAuth != "secret" || cfg.MetricsPusherCompress {
		t.Fatalf("unexpected metrics pusher config: %#v", cfg)
	}
	if len(cfg.MetricsPusherExtraLabels) != 2 || cfg.MetricsPusherExtraLabels[0] != "cluster=local" || cfg.MetricsPusherExtraLabels[1] != "role=realtime" {
		t.Fatalf("extra labels = %#v", cfg.MetricsPusherExtraLabels)
	}
	if cfg.MetricsPusherInterval.Milliseconds() != 250 || cfg.MetricsPusherTimeout.Milliseconds() != 125 {
		t.Fatalf("pusher durations = %s/%s", cfg.MetricsPusherInterval, cfg.MetricsPusherTimeout)
	}

	t.Setenv("METRICS_PUSHER_EXTRA_LABELS", "broken")
	if _, err = Load(); err == nil {
		t.Fatal("expected malformed extra label to fail")
	}
}
