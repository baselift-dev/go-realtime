package server

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/supabase-community/go-realtime/internal/cluster"
	"github.com/supabase-community/go-realtime/internal/store"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

const (
	controlUpsertTenant       = "upsert_tenant"
	controlDeleteTenant       = "delete_tenant"
	controlUpdateMigrations   = "update_migrations_ran"
	controlUpsertFeatureFlag  = "upsert_feature_flag"
	controlDeleteFeatureFlag  = "delete_feature_flag"
	controlRPCDefaultTimeout  = 30 * time.Second
	controlRPCEncryptionLabel = "go-realtime-control-rpc-v1"
)

// controlRPCRequest contains control-database writes that native Realtime
// executes on a node in DB_MASTER_REGION. The serialized form is encrypted
// before it enters the PostgreSQL-backed Go cluster bus because tenant inputs
// can contain JWT material and tenant-database credentials.
type controlRPCRequest struct {
	Operation     string        `json:"operation"`
	TenantID      string        `json:"tenant_id,omitempty"`
	Tenant        tenant.Upsert `json:"tenant,omitempty"`
	MigrationsRan int           `json:"migrations_ran,omitempty"`
	FlagName      string        `json:"flag_name,omitempty"`
	FlagEnabled   bool          `json:"flag_enabled,omitempty"`
	FlagID        string        `json:"flag_id,omitempty"`
}

type controlTenantPrivate struct {
	JWTSecret                  *string        `json:"jwt_secret,omitempty"`
	JWTJWKS                    map[string]any `json:"jwt_jwks,omitempty"`
	PostgresCDCDefault         string         `json:"postgres_cdc_default,omitempty"`
	MaxPresenceEventsPerSecond int            `json:"max_presence_events_per_second"`
	MaxPayloadSizeInKB         int            `json:"max_payload_size_in_kb"`
	MaxBytesPerSecond          int            `json:"max_bytes_per_second"`
	Suspend                    bool           `json:"suspend"`
	MigrationsRan              int            `json:"migrations_ran"`
	BroadcastAdapter           string         `json:"broadcast_adapter,omitempty"`
	FeatureFlags               map[string]any `json:"feature_flags,omitempty"`
	UpdatedAt                  time.Time      `json:"updated_at"`
}

type controlRPCResponse struct {
	Tenant          tenant.Tenant        `json:"tenant,omitempty"`
	TenantPrivate   controlTenantPrivate `json:"tenant_private,omitempty"`
	Previous        tenant.Tenant        `json:"previous,omitempty"`
	PreviousPrivate controlTenantPrivate `json:"previous_private,omitempty"`
	HadPrevious     bool                 `json:"had_previous,omitempty"`
	Created         bool                 `json:"created,omitempty"`
	FeatureFlag     store.FeatureFlag    `json:"feature_flag,omitempty"`
	Error           string               `json:"error,omitempty"`
	ErrorCode       string               `json:"error_code,omitempty"`
}

type controlUpsertResult struct {
	Tenant      tenant.Tenant
	Previous    tenant.Tenant
	HadPrevious bool
	Created     bool
}

func (s *Server) routeControlWrites() bool {
	return s.cluster != nil && s.cfg.DBMasterRegion != "" && s.cfg.Region != s.cfg.DBMasterRegion
}

func (s *Server) upsertControlTenant(ctx context.Context, id string, input tenant.Upsert) (controlUpsertResult, error) {
	if !s.routeControlWrites() {
		prepared, previous, hadPrevious, err := s.prepareControlTenant(ctx, id, input)
		if err != nil {
			return controlUpsertResult{}, err
		}
		value, created, err := s.store.Upsert(ctx, id, prepared)
		return controlUpsertResult{Tenant: value, Previous: previous, HadPrevious: hadPrevious, Created: created}, err
	}
	response, err := s.callControlMaster(ctx, controlRPCRequest{Operation: controlUpsertTenant, TenantID: id, Tenant: input})
	if err != nil {
		return controlUpsertResult{}, err
	}
	if err = response.responseError(); err != nil {
		return controlUpsertResult{}, err
	}
	return controlUpsertResult{
		Tenant:      restoreControlTenant(response.Tenant, response.TenantPrivate),
		Previous:    restoreControlTenant(response.Previous, response.PreviousPrivate),
		HadPrevious: response.HadPrevious,
		Created:     response.Created,
	}, nil
}

func (s *Server) prepareControlTenant(ctx context.Context, id string, input tenant.Upsert) (tenant.Upsert, tenant.Tenant, bool, error) {
	previous, err := s.store.Get(ctx, id)
	if err == nil {
		mergeUpdate(&input, previous)
		return input, previous, true, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return tenant.Upsert{}, tenant.Tenant{}, false, err
	}
	input.ExternalID = id
	// Native creates a new tenant through update/2 and derives its initial
	// display name from the path external_id.
	input.Name = &id
	input = tenant.ApplyDefaults(input, s.cfg)
	defaultBools(&input)
	return input, tenant.Tenant{}, false, nil
}

func (s *Server) deleteControlTenant(ctx context.Context, id string) error {
	if !s.routeControlWrites() {
		return s.store.Delete(ctx, id)
	}
	response, err := s.callControlMaster(ctx, controlRPCRequest{Operation: controlDeleteTenant, TenantID: id})
	if err != nil {
		return err
	}
	return response.responseError()
}

func (s *Server) updateControlMigrationsRan(ctx context.Context, id string, count int) error {
	if !s.routeControlWrites() {
		return s.store.UpdateMigrationsRan(ctx, id, count)
	}
	response, err := s.callControlMaster(ctx, controlRPCRequest{Operation: controlUpdateMigrations, TenantID: id, MigrationsRan: count})
	if err != nil {
		return err
	}
	return response.responseError()
}

func (s *Server) upsertControlFeatureFlag(ctx context.Context, name string, enabled bool) (store.FeatureFlag, error) {
	if !s.routeControlWrites() {
		return s.store.UpsertFeatureFlag(ctx, name, enabled)
	}
	response, err := s.callControlMaster(ctx, controlRPCRequest{Operation: controlUpsertFeatureFlag, FlagName: name, FlagEnabled: enabled})
	if err != nil {
		return store.FeatureFlag{}, err
	}
	if err = response.responseError(); err != nil {
		return store.FeatureFlag{}, err
	}
	return response.FeatureFlag, nil
}

func (s *Server) deleteControlFeatureFlag(ctx context.Context, id string) error {
	if !s.routeControlWrites() {
		return s.store.DeleteFeatureFlag(ctx, id)
	}
	response, err := s.callControlMaster(ctx, controlRPCRequest{Operation: controlDeleteFeatureFlag, FlagID: id})
	if err != nil {
		return err
	}
	return response.responseError()
}

func (s *Server) callControlMaster(ctx context.Context, request controlRPCRequest) (controlRPCResponse, error) {
	if s.cluster == nil {
		return controlRPCResponse{}, fmt.Errorf("control RPC requires clustering")
	}
	timeout := s.cfg.RPCTimeout
	if timeout <= 0 {
		timeout = controlRPCDefaultTimeout
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	requestID := uuid.NewString()
	nodes, err := s.cluster.Nodes(callCtx)
	if err != nil {
		return controlRPCResponse{}, fmt.Errorf("list control RPC nodes: %w", err)
	}
	candidates := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if node.Region == s.cfg.DBMasterRegion {
			candidates = append(candidates, node.ID)
		}
	}
	if len(candidates) == 0 {
		return controlRPCResponse{}, fmt.Errorf("master region %q is unavailable", s.cfg.DBMasterRegion)
	}
	digest := sha256.Sum256([]byte(requestID))
	target := candidates[binary.BigEndian.Uint64(digest[:8])%uint64(len(candidates))]
	raw, err := json.Marshal(request)
	if err != nil {
		return controlRPCResponse{}, err
	}
	sealed, err := s.sealControlPayload(raw, controlAAD("control_request", requestID, target))
	if err != nil {
		return controlRPCResponse{}, err
	}
	responses := make(chan controlRPCResponse, 1)
	s.controlRPCMu.Lock()
	s.controlRPC[requestID] = responses
	s.controlRPCMu.Unlock()
	defer func() {
		s.controlRPCMu.Lock()
		delete(s.controlRPC, requestID)
		s.controlRPCMu.Unlock()
	}()
	if err = s.cluster.Publish(callCtx, cluster.Event{Kind: "control_request", Event: target, SenderID: requestID, Binary: sealed}); err != nil {
		return controlRPCResponse{}, fmt.Errorf("publish control RPC: %w", err)
	}
	select {
	case response := <-responses:
		return response, nil
	case <-callCtx.Done():
		return controlRPCResponse{}, fmt.Errorf("control RPC to master region %q: %w", s.cfg.DBMasterRegion, callCtx.Err())
	}
}

func (s *Server) handleControlRequest(event cluster.Event) {
	if s.cluster == nil || event.Event != s.cluster.NodeID() || s.cfg.DBMasterRegion == "" || s.cfg.Region != s.cfg.DBMasterRegion {
		return
	}
	raw, err := s.openControlPayload(event.Binary, controlAAD("control_request", event.SenderID, event.Event))
	if err != nil {
		slog.Warn("control RPC request decrypt failed", "request_id", event.SenderID, "error", err)
		return
	}
	var request controlRPCRequest
	if err = json.Unmarshal(raw, &request); err != nil {
		slog.Warn("control RPC request decode failed", "request_id", event.SenderID, "error", err)
		return
	}
	timeout := s.cfg.RPCTimeout
	if timeout <= 0 {
		timeout = controlRPCDefaultTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	response := s.executeControlRequest(ctx, request)
	cancel()
	responseRaw, err := json.Marshal(response)
	if err != nil {
		slog.Warn("control RPC response encode failed", "request_id", event.SenderID, "error", err)
		return
	}
	sealed, err := s.sealControlPayload(responseRaw, controlAAD("control_response", event.SenderID, event.Source))
	if err != nil {
		slog.Warn("control RPC response encrypt failed", "request_id", event.SenderID, "error", err)
		return
	}
	responseCtx, responseCancel := context.WithTimeout(context.Background(), timeout)
	defer responseCancel()
	if err = s.cluster.Publish(responseCtx, cluster.Event{Kind: "control_response", Event: event.Source, SenderID: event.SenderID, Binary: sealed}); err != nil {
		slog.Warn("control RPC response publish failed", "request_id", event.SenderID, "error", err)
	}
}

func (s *Server) executeControlRequest(ctx context.Context, request controlRPCRequest) controlRPCResponse {
	var response controlRPCResponse
	var err error
	switch request.Operation {
	case controlUpsertTenant:
		var prepared tenant.Upsert
		var value tenant.Tenant
		prepared, response.Previous, response.HadPrevious, err = s.prepareControlTenant(ctx, request.TenantID, request.Tenant)
		if response.HadPrevious {
			response.PreviousPrivate = controlTenantPrivateFrom(response.Previous)
		}
		if err == nil {
			value, response.Created, err = s.store.Upsert(ctx, request.TenantID, prepared)
		}
		if err == nil {
			response.Tenant = value
			response.TenantPrivate = controlTenantPrivateFrom(value)
		}
	case controlDeleteTenant:
		err = s.store.Delete(ctx, request.TenantID)
	case controlUpdateMigrations:
		err = s.store.UpdateMigrationsRan(ctx, request.TenantID, request.MigrationsRan)
	case controlUpsertFeatureFlag:
		response.FeatureFlag, err = s.store.UpsertFeatureFlag(ctx, request.FlagName, request.FlagEnabled)
	case controlDeleteFeatureFlag:
		err = s.store.DeleteFeatureFlag(ctx, request.FlagID)
	default:
		err = fmt.Errorf("unsupported control RPC operation %q", request.Operation)
	}
	if err != nil {
		response.Error = err.Error()
		if errors.Is(err, store.ErrNotFound) {
			response.ErrorCode = "not_found"
		}
	}
	return response
}

func (s *Server) handleControlResponse(event cluster.Event) {
	if s.cluster == nil || event.Event != s.cluster.NodeID() {
		return
	}
	raw, err := s.openControlPayload(event.Binary, controlAAD("control_response", event.SenderID, event.Event))
	if err != nil {
		slog.Warn("control RPC response decrypt failed", "request_id", event.SenderID, "error", err)
		return
	}
	var response controlRPCResponse
	if json.Unmarshal(raw, &response) != nil {
		return
	}
	s.controlRPCMu.Lock()
	destination := s.controlRPC[event.SenderID]
	s.controlRPCMu.Unlock()
	if destination != nil {
		select {
		case destination <- response:
		default:
		}
	}
}

func (s *Server) sealControlPayload(plain, additionalData []byte) ([]byte, error) {
	gcm, err := s.controlCipher()
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return append(nonce, gcm.Seal(nil, nonce, plain, additionalData)...), nil
}

func (s *Server) openControlPayload(sealed, additionalData []byte) ([]byte, error) {
	gcm, err := s.controlCipher()
	if err != nil {
		return nil, err
	}
	if len(sealed) < gcm.NonceSize() {
		return nil, fmt.Errorf("invalid encrypted control RPC payload")
	}
	nonce, ciphertext := sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():]
	plain, err := gcm.Open(nil, nonce, ciphertext, additionalData)
	if err != nil {
		return nil, fmt.Errorf("authenticate control RPC payload: %w", err)
	}
	return plain, nil
}

func (s *Server) controlCipher() (cipher.AEAD, error) {
	material := s.cfg.DBEncryptionKey
	if material == "" && len(s.cfg.APIJWTSecrets) > 0 {
		material = s.cfg.APIJWTSecrets[0]
	}
	if material == "" {
		return nil, fmt.Errorf("control RPC encryption key is unavailable")
	}
	key := sha256.Sum256([]byte(controlRPCEncryptionLabel + "\x00" + material))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func controlAAD(kind, requestID, target string) []byte {
	return []byte(kind + "\x00" + requestID + "\x00" + target)
}

func controlTenantPrivateFrom(value tenant.Tenant) controlTenantPrivate {
	return controlTenantPrivate{
		JWTSecret: value.JWTSecret, JWTJWKS: value.JWTJWKS, PostgresCDCDefault: value.PostgresCDCDefault,
		MaxPresenceEventsPerSecond: value.MaxPresenceEventsPerSecond, MaxPayloadSizeInKB: value.MaxPayloadSizeInKB,
		MaxBytesPerSecond: value.MaxBytesPerSecond, Suspend: value.Suspend, MigrationsRan: value.MigrationsRan,
		BroadcastAdapter: value.BroadcastAdapter, FeatureFlags: value.FeatureFlags, UpdatedAt: value.UpdatedAt,
	}
}

func restoreControlTenant(value tenant.Tenant, private controlTenantPrivate) tenant.Tenant {
	value.JWTSecret = private.JWTSecret
	value.JWTJWKS = private.JWTJWKS
	value.PostgresCDCDefault = private.PostgresCDCDefault
	value.MaxPresenceEventsPerSecond = private.MaxPresenceEventsPerSecond
	value.MaxPayloadSizeInKB = private.MaxPayloadSizeInKB
	value.MaxBytesPerSecond = private.MaxBytesPerSecond
	value.Suspend = private.Suspend
	value.MigrationsRan = private.MigrationsRan
	value.BroadcastAdapter = private.BroadcastAdapter
	value.FeatureFlags = private.FeatureFlags
	value.UpdatedAt = private.UpdatedAt
	return value
}

func (response controlRPCResponse) responseError() error {
	if response.Error == "" {
		return nil
	}
	if response.ErrorCode == "not_found" {
		return fmt.Errorf("%s: %w", response.Error, store.ErrNotFound)
	}
	return errors.New(response.Error)
}
