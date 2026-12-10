package server

import (
	"testing"

	"github.com/supabase-community/go-realtime/internal/config"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

func TestDefaultRealtimeRegionMappingMatchesPinnedNative(t *testing.T) {
	tests := map[string]string{
		"ap-east-1": "ap-southeast-1", "ap-southeast-2": "ap-southeast-2",
		"ca-central-1": "us-east-1", "eu-central-1": "eu-west-2",
		"eu-west-3": "eu-west-2", "sa-east-1": "us-east-1",
		"us-east-2": "us-east-1", "us-west-2": "us-west-1", "unknown": "",
	}
	for platform, want := range tests {
		if got := defaultRealtimeRegion(platform); got != want {
			t.Errorf("defaultRealtimeRegion(%q)=%q want=%q", platform, got, want)
		}
	}
}

func TestConfiguredRegionMappingOverridesDefaults(t *testing.T) {
	value := tenant.Tenant{Extensions: []tenant.Extension{{Type: "postgres_cdc_rls", Settings: map[string]any{"region": "eu-central-1"}}}}
	s := &Server{cfg: config.Config{RegionMapping: map[string]string{"eu-central-1": "custom-region"}}}
	if got := s.realtimeRegion(value); got != "custom-region" {
		t.Fatalf("configured region = %q", got)
	}
	s.cfg.RegionMapping = map[string]string{}
	if got := s.realtimeRegion(value); got != "" {
		t.Fatalf("empty configured mapping must disable defaults, got %q", got)
	}
	s.cfg.RegionMapping = nil
	if got := s.realtimeRegion(value); got != "eu-west-2" {
		t.Fatalf("native default region = %q", got)
	}
}
