package server

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/supabase-community/go-realtime/internal/hub"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

func TestSubscribeCDCSkipsTenantWithoutPostgresExtension(t *testing.T) {
	server := &Server{}
	client := &client{tenant: tenant.Tenant{ExternalID: "broadcast-only"}}
	channel := &channel{sub: &hub.Subscription{ID: uuid.NewString()}}

	if err := server.subscribeCDC(context.Background(), client, channel); err != nil {
		t.Fatalf("ordinary channel should not require a postgres extension: %v", err)
	}
}
