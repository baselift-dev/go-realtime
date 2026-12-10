package config

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Address                  string
	DatabaseURL              string
	DatabaseReplicaURL       string
	DBAfterConnectQuery      string
	DBIPVersion              string
	DBPoolSize               int
	DBReplicaPoolSize        int
	DBMasterRegion           string
	DBSchema                 string
	DBEncryptionKey          string
	APIJWTSecrets            []string
	APITokenBlocklist        map[string]struct{}
	MetricsJWTSecrets        []string
	MetricsTokenBlocklist    map[string]struct{}
	MetricsPusherEnabled     bool
	MetricsPusherURL         string
	MetricsPusherUser        string
	MetricsPusherAuth        string
	MetricsPusherCompress    bool
	MetricsPusherExtraLabels []string
	MetricsPusherInterval    time.Duration
	MetricsPusherTimeout     time.Duration
	MetricsCleanerInterval   time.Duration
	LogLevel                 string
	LogsEngine               string
	LogflareLoggerBackendURL string
	LogflareAPIKey           string
	LogflareSourceID         string
	JWTClaimValidators       map[string]any
	DashboardAuth            string
	DashboardUser            string
	DashboardPassword        string
	CloudflareTeamDomain     string
	RequestIDBaggageKey      string
	Region                   string
	RegionMapping            map[string]string
	RPCTimeout               time.Duration
	MetricsRPCTimeout        time.Duration
	ShutdownTimeout          time.Duration
	TenantCacheTTL           time.Duration
	HeartbeatTimeout         time.Duration
	MaxFrameBytes            int64
	MaxHeaderBytes           int
	MaxConnections           int
	WebsocketQueueSize       int
	ClusterEnabled           bool
	ClusterHeartbeatInterval time.Duration
	ClusterNodeTimeout       time.Duration
	RebalanceCheckInterval   time.Duration
	RunJanitor               bool
	JanitorRunAfter          time.Duration
	JanitorSchedule          time.Duration
	JanitorRandomize         bool
	JanitorMaxChildren       int
	DefaultMaxUsers          int
	DefaultMaxEventsPerSec   int
	DefaultMaxPresencePerSec int
	DefaultMaxPayloadKB      int
	DefaultMaxBytesPerSec    int
	DefaultMaxChannels       int
	DefaultMaxJoinsPerSec    int
	DefaultPresenceCalls     int
	DefaultPresenceWindowMS  int
}

func Load() (Config, error) {
	port := env("PORT", "4000")
	dashboardUser, err := randomDefault("DASHBOARD_USER")
	if err != nil {
		return Config{}, fmt.Errorf("generate DASHBOARD_USER: %w", err)
	}
	dashboardPassword, err := randomDefault("DASHBOARD_PASSWORD")
	if err != nil {
		return Config{}, fmt.Errorf("generate DASHBOARD_PASSWORD: %w", err)
	}
	claimValidators := map[string]any{}
	if err := json.Unmarshal([]byte(env("JWT_CLAIM_VALIDATORS", "{}")), &claimValidators); err != nil {
		return Config{}, fmt.Errorf("JWT_CLAIM_VALIDATORS must be a JSON object: %w", err)
	}
	if claimValidators == nil {
		return Config{}, fmt.Errorf("JWT_CLAIM_VALIDATORS must be a JSON object")
	}
	extraLabels, err := metricsPusherExtraLabels(os.Getenv("METRICS_PUSHER_EXTRA_LABELS"))
	if err != nil {
		return Config{}, err
	}
	regionMapping, err := parseRegionMapping()
	if err != nil {
		return Config{}, err
	}
	databaseURL := controlDatabaseURL()
	databaseReplicaURL, err := controlReplicaDatabaseURL(databaseURL)
	if err != nil {
		return Config{}, err
	}
	c := Config{
		Address:                  env("LISTEN_ADDR", ":"+port),
		DatabaseURL:              databaseURL,
		DatabaseReplicaURL:       databaseReplicaURL,
		DBAfterConnectQuery:      os.Getenv("DB_AFTER_CONNECT_QUERY"),
		DBIPVersion:              strings.TrimSpace(os.Getenv("DB_IP_VERSION")),
		DBPoolSize:               envInt("DB_POOL_SIZE", 5),
		DBReplicaPoolSize:        envInt("DB_REPLICA_POOL_SIZE", 5),
		DBMasterRegion:           strings.TrimSpace(os.Getenv("DB_MASTER_REGION")),
		DBSchema:                 env("DB_SCHEMA", "_realtime"),
		DBEncryptionKey:          os.Getenv("DB_ENC_KEY"),
		APIJWTSecrets:            nonEmpty(os.Getenv("API_JWT_SECRET"), os.Getenv("API_JWT_SECRET_NEXT")),
		APITokenBlocklist:        splitSet(os.Getenv("API_TOKEN_BLOCKLIST")),
		MetricsJWTSecrets:        nonEmpty(os.Getenv("METRICS_JWT_SECRET")),
		MetricsTokenBlocklist:    splitSet(os.Getenv("METRICS_TOKEN_BLOCKLIST")),
		MetricsPusherEnabled:     envBool("METRICS_PUSHER_ENABLED", false),
		MetricsPusherURL:         strings.TrimSpace(os.Getenv("METRICS_PUSHER_URL")),
		MetricsPusherUser:        env("METRICS_PUSHER_USER", "realtime"),
		MetricsPusherAuth:        os.Getenv("METRICS_PUSHER_AUTH"),
		MetricsPusherCompress:    envBool("METRICS_PUSHER_COMPRESS", true),
		MetricsPusherExtraLabels: extraLabels,
		MetricsPusherInterval:    durationMS("METRICS_PUSHER_INTERVAL_MS", 30_000),
		MetricsPusherTimeout:     durationMS("METRICS_PUSHER_TIMEOUT_MS", 15_000),
		MetricsCleanerInterval:   durationMS("METRICS_CLEANER_SCHEDULE_TIMER_IN_MS", 30*60_000),
		LogLevel:                 strings.ToLower(strings.TrimSpace(env("LOG_LEVEL", "info"))),
		LogsEngine:               strings.ToLower(strings.TrimSpace(os.Getenv("LOGS_ENGINE"))),
		LogflareLoggerBackendURL: strings.TrimRight(strings.TrimSpace(env("LOGFLARE_LOGGER_BACKEND_URL", "https://api.logflare.app")), "/"),
		LogflareAPIKey:           os.Getenv("LOGFLARE_API_KEY"),
		LogflareSourceID:         os.Getenv("LOGFLARE_SOURCE_ID"),
		JWTClaimValidators:       claimValidators,
		DashboardAuth:            env("DASHBOARD_AUTH", "basic_auth"),
		DashboardUser:            dashboardUser,
		DashboardPassword:        dashboardPassword,
		CloudflareTeamDomain:     strings.TrimSpace(os.Getenv("CF_TEAM_DOMAIN")),
		RequestIDBaggageKey:      env("REQUEST_ID_BAGGAGE_KEY", "request-id"),
		Region:                   env("REGION", "unknown"),
		RegionMapping:            regionMapping,
		RPCTimeout:               durationMS("RPC_TIMEOUT", 30_000),
		MetricsRPCTimeout:        durationMS("METRICS_RPC_TIMEOUT_IN_MS", 15_000),
		ShutdownTimeout:          durationMS("SHUTDOWN_TIMEOUT_MS", 10_000),
		TenantCacheTTL:           durationMS("TENANT_CACHE_EXPIRATION_IN_MS", 30_000),
		HeartbeatTimeout:         durationMS("WEBSOCKET_HEARTBEAT_TIMEOUT_MS", 90_000),
		MaxFrameBytes:            int64(envInt("WEBSOCKET_MAX_FRAME_SIZE", 5_000_000)),
		MaxHeaderBytes:           envInt("MAX_HEADER_LENGTH", 4096),
		MaxConnections:           envInt("MAX_CONNECTIONS", 1000),
		WebsocketQueueSize:       envInt("WEBSOCKET_OUTGOING_QUEUE_SIZE", 4096),
		ClusterEnabled:           envBool("CLUSTER_ENABLED", false),
		ClusterHeartbeatInterval: durationMS("CLUSTER_HEARTBEAT_INTERVAL_MS", 2_000),
		ClusterNodeTimeout:       durationMS("CLUSTER_NODE_TIMEOUT_MS", 10_000),
		RebalanceCheckInterval:   durationMS("REBALANCE_CHECK_INTERVAL_IN_MS", 10*60_000),
		RunJanitor:               envBool("RUN_JANITOR", false),
		JanitorRunAfter:          durationMS("JANITOR_RUN_AFTER_IN_MS", 10*60_000),
		JanitorSchedule:          durationMS("JANITOR_SCHEDULE_TIMER_IN_MS", 4*60*60_000),
		JanitorRandomize:         envBool("JANITOR_SCHEDULE_RANDOMIZE", true),
		JanitorMaxChildren:       envInt("JANITOR_MAX_CHILDREN", 5),
		DefaultMaxUsers:          envInt("TENANT_MAX_CONCURRENT_USERS", 200),
		DefaultMaxEventsPerSec:   envInt("TENANT_MAX_EVENTS_PER_SECOND", 100),
		DefaultMaxPresencePerSec: envInt("TENANT_MAX_PRESENCE_EVENTS_PER_SECOND", 1000),
		DefaultMaxPayloadKB:      envInt("TENANT_MAX_PAYLOAD_SIZE_IN_KB", 3000),
		DefaultMaxBytesPerSec:    envInt("TENANT_MAX_BYTES_PER_SECOND", 100_000),
		DefaultMaxChannels:       envInt("TENANT_MAX_CHANNELS_PER_CLIENT", 100),
		DefaultMaxJoinsPerSec:    envInt("TENANT_MAX_JOINS_PER_SECOND", 100),
		DefaultPresenceCalls:     envInt("CLIENT_PRESENCE_MAX_CALLS", 5),
		DefaultPresenceWindowMS:  envInt("CLIENT_PRESENCE_WINDOW_MS", 30_000),
	}
	if c.DatabaseURL == "" {
		return Config{}, fmt.Errorf("control database is required: set DATABASE_URL or DB_HOST/DB_USER/DB_PASSWORD")
	}
	if len(c.APIJWTSecrets) == 0 {
		return Config{}, fmt.Errorf("API_JWT_SECRET is required")
	}
	if len(c.MetricsJWTSecrets) == 0 {
		return Config{}, fmt.Errorf("METRICS_JWT_SECRET is required")
	}
	if c.DBEncryptionKey != "" && len(c.DBEncryptionKey) != 16 {
		return Config{}, fmt.Errorf("DB_ENC_KEY must be exactly 16 bytes for native AES-128-ECB compatibility")
	}
	if c.DBIPVersion != "" && c.DBIPVersion != "ipv4" && c.DBIPVersion != "ipv6" {
		return Config{}, fmt.Errorf("DB_IP_VERSION must be ipv4 or ipv6")
	}
	if c.DBPoolSize < 1 || c.DBReplicaPoolSize < 1 {
		return Config{}, fmt.Errorf("DB_POOL_SIZE and DB_REPLICA_POOL_SIZE must be positive")
	}
	if c.DashboardAuth != "basic_auth" && c.DashboardAuth != "zta" {
		return Config{}, fmt.Errorf("DASHBOARD_AUTH must be basic_auth or zta")
	}
	if c.DashboardAuth == "zta" && c.CloudflareTeamDomain == "" {
		return Config{}, fmt.Errorf("CF_TEAM_DOMAIN is required when DASHBOARD_AUTH=zta")
	}
	if strings.TrimSpace(c.RequestIDBaggageKey) == "" {
		return Config{}, fmt.Errorf("REQUEST_ID_BAGGAGE_KEY must not be empty")
	}
	if c.RPCTimeout <= 0 || c.MetricsRPCTimeout <= 0 {
		return Config{}, fmt.Errorf("RPC_TIMEOUT and METRICS_RPC_TIMEOUT_IN_MS must be positive")
	}
	if c.MetricsPusherInterval <= 0 || c.MetricsPusherTimeout <= 0 || c.MetricsCleanerInterval <= 0 {
		return Config{}, fmt.Errorf("metrics pusher and cleaner intervals must be positive")
	}
	if !validLogLevel(c.LogLevel) {
		return Config{}, fmt.Errorf("LOG_LEVEL is invalid: %q", c.LogLevel)
	}
	if c.LogsEngine != "" && c.LogsEngine != "logflare" {
		return Config{}, fmt.Errorf("LOGS_ENGINE must be empty or logflare")
	}
	if c.LogsEngine == "logflare" {
		if c.LogflareAPIKey == "" || c.LogflareSourceID == "" {
			return Config{}, fmt.Errorf("LOGFLARE_API_KEY and LOGFLARE_SOURCE_ID are required when LOGS_ENGINE=logflare")
		}
		u, err := url.Parse(c.LogflareLoggerBackendURL)
		if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
			return Config{}, fmt.Errorf("LOGFLARE_LOGGER_BACKEND_URL must be an absolute HTTP(S) URL")
		}
	}
	if c.WebsocketQueueSize < 1 {
		return Config{}, fmt.Errorf("WEBSOCKET_OUTGOING_QUEUE_SIZE must be positive")
	}
	if c.MaxHeaderBytes < 1 || c.MaxConnections < 1 {
		return Config{}, fmt.Errorf("MAX_HEADER_LENGTH and MAX_CONNECTIONS must be positive")
	}
	if c.ClusterHeartbeatInterval < 100*time.Millisecond {
		return Config{}, fmt.Errorf("CLUSTER_HEARTBEAT_INTERVAL_MS must be at least 100")
	}
	if c.ClusterNodeTimeout < 2*c.ClusterHeartbeatInterval {
		return Config{}, fmt.Errorf("CLUSTER_NODE_TIMEOUT_MS must be at least twice CLUSTER_HEARTBEAT_INTERVAL_MS")
	}
	if c.RebalanceCheckInterval <= 0 {
		return Config{}, fmt.Errorf("REBALANCE_CHECK_INTERVAL_IN_MS must be positive")
	}
	if c.JanitorRunAfter < 0 || c.JanitorSchedule <= 0 || c.JanitorMaxChildren < 1 {
		return Config{}, fmt.Errorf("janitor intervals must be non-negative and JANITOR_MAX_CHILDREN must be positive")
	}
	return c, nil
}

func validLogLevel(value string) bool {
	switch value {
	case "debug", "info", "notice", "warn", "warning", "error", "critical", "alert", "emergency":
		return true
	default:
		return false
	}
}

func parseRegionMapping() (map[string]string, error) {
	raw, configured := os.LookupEnv("REGION_MAPPING")
	if !configured {
		return nil, nil
	}
	var value any
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		return nil, fmt.Errorf("failed to parse REGION_MAPPING: %w", err)
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("REGION_MAPPING must be a JSON object")
	}
	mapping := make(map[string]string, len(object))
	for key, item := range object {
		region, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("REGION_MAPPING must contain only string keys and values")
		}
		mapping[key] = region
	}
	return mapping, nil
}

func metricsPusherExtraLabels(value string) ([]string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	pairs := strings.Split(value, ",")
	labels := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" {
			return nil, fmt.Errorf("METRICS_PUSHER_EXTRA_LABELS must be comma-separated key=value pairs")
		}
		labels = append(labels, strings.TrimSpace(parts[0])+"="+strings.TrimSpace(parts[1]))
	}
	return labels, nil
}

func randomDefault(key string) (string, error) {
	if value := os.Getenv(key); value != "" {
		return value, nil
	}
	raw := make([]byte, 12)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}

func envBool(k string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func controlDatabaseURL() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	host, user, pass := os.Getenv("DB_HOST"), os.Getenv("DB_USER"), os.Getenv("DB_PASSWORD")
	if host == "" || user == "" || pass == "" {
		return ""
	}
	sslMode := os.Getenv("DB_SSLMODE")
	if sslMode == "" {
		if envBool("DB_SSL", false) {
			if os.Getenv("DB_SSL_CA_CERT") != "" {
				sslMode = "verify-full"
			} else {
				sslMode = "require"
			}
		} else {
			sslMode = "disable"
		}
	}
	u := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, pass),
		Host:   net.JoinHostPort(host, env("DB_PORT", "5432")),
		Path:   "/" + env("DB_NAME", "postgres"),
	}
	query := u.Query()
	query.Set("sslmode", sslMode)
	if sslMode == "verify-full" && os.Getenv("DB_SSL_CA_CERT") != "" {
		query.Set("sslrootcert", os.Getenv("DB_SSL_CA_CERT"))
	}
	u.RawQuery = query.Encode()
	return u.String()
}

func controlReplicaDatabaseURL(primary string) (string, error) {
	region := strings.TrimSpace(os.Getenv("REGION"))
	masterRegion := strings.TrimSpace(os.Getenv("DB_MASTER_REGION"))
	if primary == "" || masterRegion == "" || region == masterRegion {
		return "", nil
	}
	u, err := url.Parse(primary)
	if err != nil {
		return "", fmt.Errorf("parse control database URL for replica: %w", err)
	}
	replicaHost := strings.TrimSpace(os.Getenv("DB_REPLICA_HOST"))
	if replicaHost == "" {
		replicaHost = regionalReplicaHost(region, u.Hostname())
	}
	if replicaHost == "" {
		return "", nil
	}
	port := u.Port()
	if port == "" {
		port = env("DB_PORT", "5432")
	}
	u.Host = net.JoinHostPort(replicaHost, port)
	return u.String(), nil
}

func regionalReplicaHost(region, primaryHost string) string {
	var key string
	if os.Getenv("AWS_EXECUTION_ENV") == "AWS_ECS_FARGATE" {
		key = map[string]string{
			"ap-southeast-1": "DB_HOST_REPLICA_SIN",
			"ap-southeast-2": "DB_HOST_REPLICA_SIN",
			"eu-west-2":      "DB_HOST_REPLICA_FRA",
			"us-east-1":      "DB_HOST_REPLICA_IAD",
			"us-west-1":      "DB_HOST_REPLICA_SJC",
			"us-west-2":      "DB_HOST_REPLICA_SJC",
		}[region]
	} else {
		key = map[string]string{
			"sea": "DB_HOST_REPLICA_SJC",
			"sjc": "DB_HOST_REPLICA_SJC",
			"gru": "DB_HOST_REPLICA_IAD",
			"iad": "DB_HOST_REPLICA_IAD",
			"sin": "DB_HOST_REPLICA_SIN",
			"maa": "DB_HOST_REPLICA_SIN",
			"syd": "DB_HOST_REPLICA_SIN",
			"lhr": "DB_HOST_REPLICA_FRA",
			"fra": "DB_HOST_REPLICA_FRA",
		}[region]
	}
	if key == "" {
		return ""
	}
	if host := strings.TrimSpace(os.Getenv(key)); host != "" {
		return host
	}
	// Native config creates known-region replica repos with DB_HOST as the
	// fallback when the region-specific host is omitted.
	return primaryHost
}

func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func envInt(k string, fallback int) int {
	v := os.Getenv(k)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func durationMS(k string, fallback int) time.Duration {
	return time.Duration(envInt(k, fallback)) * time.Millisecond
}

func nonEmpty(values ...string) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			out = append(out, v)
		}
	}
	return out
}

func splitSet(v string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out[item] = struct{}{}
		}
	}
	return out
}
