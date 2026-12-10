package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type config struct {
	Scenario       string
	Duration       time.Duration
	Levels         []int
	Messages       int
	Output         string
	HTTPURLs       []string
	WSURLs         []string
	DatabaseURL    string
	AdminSecret    string
	TenantSecret   string
	ComposeFile    string
	ComposeProject string
	CDCInterval    time.Duration
}

type report struct {
	Scenario  string         `json:"scenario"`
	StartedAt time.Time      `json:"started_at"`
	EndedAt   time.Time      `json:"ended_at"`
	Passed    bool           `json:"passed"`
	Config    map[string]any `json:"config"`
	Results   any            `json:"results,omitempty"`
	Error     string         `json:"error,omitempty"`
}

func main() {
	cfg, err := parseConfig()
	if err != nil {
		fmt.Fprintln(os.Stderr, "CONFIG ERROR:", err)
		os.Exit(2)
	}
	started := time.Now().UTC()
	r := report{
		Scenario: cfg.Scenario, StartedAt: started,
		Config: map[string]any{
			"duration": cfg.Duration.String(), "levels": cfg.Levels, "messages": cfg.Messages, "cdc_interval": cfg.CDCInterval.String(),
			"http_urls": cfg.HTTPURLs, "ws_urls": cfg.WSURLs, "database_url": redactDSN(cfg.DatabaseURL),
		},
	}
	ctx := context.Background()
	runner, err := newRunner(ctx, cfg)
	if err == nil {
		defer runner.Close()
		err = runner.prepare(ctx)
	}
	if err == nil {
		switch cfg.Scenario {
		case "capacity":
			r.Results, err = runner.capacity(ctx)
		case "mixed":
			r.Results, err = runner.mixed(ctx, cfg.Duration, false)
		case "slow":
			r.Results, err = runner.slowConsumer(ctx)
		case "reconnect":
			r.Results, err = runner.reconnectStorm(ctx)
		case "cdc":
			r.Results, err = runner.cdcFault(ctx)
		case "soak":
			r.Results, err = runner.mixed(ctx, cfg.Duration, true)
		default:
			err = fmt.Errorf("unknown scenario %q", cfg.Scenario)
		}
	}
	r.EndedAt = time.Now().UTC()
	r.Passed = err == nil
	if err != nil {
		r.Error = err.Error()
	}
	raw, marshalErr := json.MarshalIndent(r, "", "  ")
	if marshalErr != nil {
		fmt.Fprintln(os.Stderr, "REPORT ERROR:", marshalErr)
		os.Exit(1)
	}
	if cfg.Output != "" {
		if mkdirErr := os.MkdirAll(filepath.Dir(cfg.Output), 0o755); mkdirErr != nil {
			fmt.Fprintln(os.Stderr, "OUTPUT ERROR:", mkdirErr)
			os.Exit(1)
		}
		if writeErr := os.WriteFile(cfg.Output, append(raw, '\n'), 0o644); writeErr != nil {
			fmt.Fprintln(os.Stderr, "OUTPUT ERROR:", writeErr)
			os.Exit(1)
		}
	}
	fmt.Println(string(raw))
	if err != nil {
		os.Exit(1)
	}
}

func parseConfig() (config, error) {
	var cfg config
	var levels, httpURLs, wsURLs string
	flag.StringVar(&cfg.Scenario, "scenario", "capacity", "capacity, mixed, slow, reconnect, cdc, or soak")
	flag.DurationVar(&cfg.Duration, "duration", time.Minute, "mixed/soak run duration")
	flag.StringVar(&levels, "levels", "250,500,750,1000,1250,1300", "capacity connection levels; 130% proves 30% headroom")
	flag.IntVar(&cfg.Messages, "messages", 20, "broadcast messages per capacity level")
	flag.StringVar(&cfg.Output, "output", "", "optional JSON report path")
	flag.StringVar(&httpURLs, "http-urls", env("LOAD_HTTP_URLS", "http://localhost:14500,http://localhost:14501"), "comma-separated node HTTP URLs")
	flag.StringVar(&wsURLs, "ws-urls", env("LOAD_WS_URLS", "ws://localhost:14500/socket/websocket,ws://localhost:14501/socket/websocket"), "comma-separated node WebSocket URLs")
	flag.StringVar(&cfg.DatabaseURL, "database-url", env("LOAD_DATABASE_URL", "postgres://postgres:postgres@localhost:26432/postgres?sslmode=disable"), "load-test PostgreSQL DSN")
	flag.StringVar(&cfg.AdminSecret, "admin-secret", env("LOAD_ADMIN_SECRET", "load-test-admin-secret-with-at-least-32-characters"), "Admin and metrics JWT secret")
	flag.StringVar(&cfg.TenantSecret, "tenant-secret", env("LOAD_TENANT_SECRET", "load-test-tenant-secret-with-at-least-32-characters"), "load tenant JWT secret")
	flag.StringVar(&cfg.ComposeFile, "compose-file", env("LOAD_COMPOSE_FILE", "compose.load.yml"), "compose file used for fault injection")
	flag.StringVar(&cfg.ComposeProject, "compose-project", env("LOAD_COMPOSE_PROJECT", "go-realtime-load"), "compose project name")
	flag.DurationVar(&cfg.CDCInterval, "cdc-interval", 0, "override mixed/soak CDC insert interval; zero uses the scenario default")
	flag.Parse()
	cfg.HTTPURLs = splitCSV(httpURLs)
	cfg.WSURLs = splitCSV(wsURLs)
	for _, raw := range splitCSV(levels) {
		var level int
		if _, err := fmt.Sscanf(raw, "%d", &level); err != nil || level < 2 {
			return cfg, fmt.Errorf("invalid capacity level %q", raw)
		}
		cfg.Levels = append(cfg.Levels, level)
	}
	if len(cfg.HTTPURLs) != len(cfg.WSURLs) || len(cfg.HTTPURLs) == 0 {
		return cfg, fmt.Errorf("HTTP and WebSocket URL lists must be non-empty and have equal length")
	}
	if cfg.Duration <= 0 || cfg.Messages < 1 {
		return cfg, fmt.Errorf("duration and messages must be positive")
	}
	if cfg.CDCInterval < 0 || cfg.CDCInterval > 0 && cfg.CDCInterval < time.Millisecond {
		return cfg, fmt.Errorf("cdc interval must be zero or at least 1ms")
	}
	return cfg, nil
}

func splitCSV(raw string) []string {
	var out []string
	for _, value := range strings.Split(raw, ",") {
		if value = strings.TrimSpace(value); value != "" {
			out = append(out, strings.TrimRight(value, "/"))
		}
	}
	return out
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func redactDSN(raw string) string {
	if at := strings.LastIndex(raw, "@"); at >= 0 {
		if scheme := strings.Index(raw, "://"); scheme >= 0 {
			return raw[:scheme+3] + "***@" + raw[at+1:]
		}
	}
	return "***"
}
