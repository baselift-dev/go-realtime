package server

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/supabase-community/go-realtime/internal/cluster"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

type cdcOwnerRequest struct {
	Tenant    tenant.Tenant `json:"tenant"`
	ResetSlot bool          `json:"reset_slot"`
}

type cdcOwnerResponse struct {
	Error string `json:"error,omitempty"`
}

func (s *Server) cdcOwner(ctx context.Context, value tenant.Tenant) (string, error) {
	if s.cluster == nil {
		return "", nil
	}
	targetRegion := s.realtimeRegion(value)
	if targetRegion == "" {
		return s.cluster.NodeID(), nil
	}
	nodes, err := s.cluster.Nodes(ctx)
	if err != nil {
		return "", err
	}
	candidates := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if node.Region == targetRegion {
			candidates = append(candidates, node.ID)
		}
	}
	if len(candidates) == 0 {
		// Native launch_node/3 falls back to the requesting node when no node
		// exists in the translated tenant region.
		return s.cluster.NodeID(), nil
	}
	digest := sha256.Sum256([]byte(value.ExternalID))
	return candidates[binary.BigEndian.Uint64(digest[:8])%uint64(len(candidates))], nil
}

func (s *Server) realtimeRegion(value tenant.Tenant) string {
	settings, ok := value.PostgresSettings()
	if !ok {
		return ""
	}
	platformRegion, _ := settings["region"].(string)
	if s.cfg.RegionMapping != nil {
		return s.cfg.RegionMapping[platformRegion]
	}
	return defaultRealtimeRegion(platformRegion)
}

func defaultRealtimeRegion(platformRegion string) string {
	switch platformRegion {
	case "ap-east-1", "ap-northeast-1", "ap-northeast-2", "ap-south-1", "ap-southeast-1":
		return "ap-southeast-1"
	case "ap-southeast-2":
		return "ap-southeast-2"
	case "ca-central-1", "sa-east-1", "us-east-1", "us-east-2":
		return "us-east-1"
	case "eu-central-1", "eu-central-2", "eu-north-1", "eu-west-1", "eu-west-2", "eu-west-3":
		return "eu-west-2"
	case "us-west-1", "us-west-2":
		return "us-west-1"
	default:
		return ""
	}
}

func (s *Server) ensureCDCOwner(ctx context.Context, target string, value tenant.Tenant, resetSlot bool) error {
	if s.cluster == nil || target == "" || target == s.cluster.NodeID() {
		return s.cdc.Ensure(ctx, value, resetSlot)
	}
	timeout := s.cfg.RPCTimeout
	if timeout <= 0 {
		timeout = controlRPCDefaultTimeout
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	requestID := uuid.NewString()
	raw, err := json.Marshal(cdcOwnerRequest{Tenant: value, ResetSlot: resetSlot})
	if err != nil {
		return err
	}
	sealed, err := s.sealControlPayload(raw, controlAAD("cdc_owner_request", requestID, target))
	if err != nil {
		return err
	}
	responses := make(chan cdcOwnerResponse, 1)
	s.cdcOwnerRPCMu.Lock()
	s.cdcOwnerRPC[requestID] = responses
	s.cdcOwnerRPCMu.Unlock()
	defer func() {
		s.cdcOwnerRPCMu.Lock()
		delete(s.cdcOwnerRPC, requestID)
		s.cdcOwnerRPCMu.Unlock()
	}()
	if err = s.cluster.Publish(callCtx, cluster.Event{Kind: "cdc_owner_request", Event: target, SenderID: requestID, Binary: sealed}); err != nil {
		return fmt.Errorf("publish CDC owner request: %w", err)
	}
	select {
	case response := <-responses:
		if response.Error != "" {
			return fmt.Errorf("CDC owner %s: %s", target, response.Error)
		}
		return nil
	case <-callCtx.Done():
		return fmt.Errorf("CDC owner %s: %w", target, callCtx.Err())
	}
}

func (s *Server) handleCDCOwnerRequest(event cluster.Event) {
	if s.cluster == nil || event.Event != s.cluster.NodeID() {
		return
	}
	raw, err := s.openControlPayload(event.Binary, controlAAD("cdc_owner_request", event.SenderID, event.Event))
	if err != nil {
		slog.Warn("CDC owner request decrypt failed", "request_id", event.SenderID, "error", err)
		return
	}
	var request cdcOwnerRequest
	if err = json.Unmarshal(raw, &request); err != nil {
		slog.Warn("CDC owner request decode failed", "request_id", event.SenderID, "error", err)
		return
	}
	timeout := s.cfg.RPCTimeout
	if timeout <= 0 {
		timeout = controlRPCDefaultTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	err = s.cdc.Ensure(ctx, request.Tenant, request.ResetSlot)
	cancel()
	response := cdcOwnerResponse{}
	if err != nil {
		response.Error = err.Error()
	}
	responseRaw, _ := json.Marshal(response)
	sealed, err := s.sealControlPayload(responseRaw, controlAAD("cdc_owner_response", event.SenderID, event.Source))
	if err != nil {
		slog.Warn("CDC owner response encrypt failed", "request_id", event.SenderID, "error", err)
		return
	}
	responseCtx, responseCancel := context.WithTimeout(context.Background(), timeout)
	defer responseCancel()
	if err = s.cluster.Publish(responseCtx, cluster.Event{Kind: "cdc_owner_response", Event: event.Source, SenderID: event.SenderID, Binary: sealed}); err != nil {
		slog.Warn("CDC owner response publish failed", "request_id", event.SenderID, "error", err)
	}
}

func (s *Server) handleCDCOwnerResponse(event cluster.Event) {
	if s.cluster == nil || event.Event != s.cluster.NodeID() {
		return
	}
	raw, err := s.openControlPayload(event.Binary, controlAAD("cdc_owner_response", event.SenderID, event.Event))
	if err != nil {
		slog.Warn("CDC owner response decrypt failed", "request_id", event.SenderID, "error", err)
		return
	}
	var response cdcOwnerResponse
	if json.Unmarshal(raw, &response) != nil {
		return
	}
	s.cdcOwnerRPCMu.Lock()
	destination := s.cdcOwnerRPC[event.SenderID]
	s.cdcOwnerRPCMu.Unlock()
	if destination != nil {
		select {
		case destination <- response:
		default:
		}
	}
}

func (s *Server) runCDCPlacementMonitor(ctx context.Context) {
	defer close(s.placementDone)
	recoveryInterval := s.cfg.ClusterHeartbeatInterval
	if recoveryInterval < time.Second {
		recoveryInterval = time.Second
	}
	rebalanceInterval := s.cfg.RebalanceCheckInterval
	if rebalanceInterval <= 0 {
		rebalanceInterval = 10 * time.Minute
	}
	recoveryTicker := time.NewTicker(recoveryInterval)
	rebalanceTicker := time.NewTicker(rebalanceInterval)
	defer recoveryTicker.Stop()
	defer rebalanceTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-recoveryTicker.C:
			s.recoverPlacedCDC(ctx)
		case <-rebalanceTicker.C:
			s.rebalancePlacedCDC(ctx)
		}
	}
}

func (s *Server) recoverPlacedCDC(parent context.Context) {
	for _, value := range s.cdc.PassiveTenants() {
		ctx, cancel := context.WithTimeout(parent, 2*time.Second)
		connected, err := s.cluster.CDCConnected(ctx, value.ExternalID)
		cancel()
		if err != nil || connected {
			continue
		}
		ctx, cancel = context.WithTimeout(parent, controlRPCDefaultTimeout)
		owner, ownerErr := s.cdcOwner(ctx, value)
		if ownerErr == nil {
			ownerErr = s.ensureCDCOwner(ctx, owner, value, false)
		}
		cancel()
		if ownerErr != nil && parent.Err() == nil {
			slog.Warn("recover placed CDC owner failed", "tenant", value.ExternalID, "error", ownerErr)
		}
	}
}

func (s *Server) rebalancePlacedCDC(parent context.Context) {
	for _, value := range s.cdc.ManagedTenants() {
		if !s.cdc.Connected(value.ExternalID) {
			continue
		}
		ctx, cancel := context.WithTimeout(parent, controlRPCDefaultTimeout)
		owner, err := s.cdcOwner(ctx, value)
		if err == nil && owner != s.cluster.NodeID() {
			// Establish a retrying standby before releasing the wrong-region
			// owner. Both use the same tenant advisory lock and durable slot.
			err = s.ensureCDCOwner(ctx, owner, value, false)
			if err == nil {
				s.cdc.StopTenant(value.ExternalID)
			}
		}
		cancel()
		if err != nil && parent.Err() == nil {
			slog.Warn("rebalance placed CDC owner failed", "tenant", value.ExternalID, "error", err)
		}
	}
}

func (s *Server) releaseCDCOwner(tenantID string) {
	s.cdc.StopTenant(tenantID)
	if s.cluster == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.cluster.Publish(ctx, cluster.Event{Kind: "cdc_release", TenantID: tenantID}); err != nil {
		slog.Warn("publish CDC owner release failed", "tenant", tenantID, "error", err)
	}
}
