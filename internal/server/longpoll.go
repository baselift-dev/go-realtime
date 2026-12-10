package server

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/supabase-community/go-realtime/internal/auth"
	"github.com/supabase-community/go-realtime/internal/cluster"
	"github.com/supabase-community/go-realtime/internal/hub"
	"github.com/supabase-community/go-realtime/internal/protocol"
)

const (
	longPollWindow       = 10 * time.Second
	longPollIdleTimeout  = 15 * time.Second
	longPollMaximumInput = 10_000_000
)

type longPollSession struct {
	token    string
	client   *client
	lastPoll atomic.Int64
	pollMu   sync.Mutex
}

type longPollResult struct {
	Status   int      `json:"status"`
	Token    string   `json:"token,omitempty"`
	Messages []string `json:"messages"`
}

type longPollRPCRequest struct {
	Method      string `json:"method"`
	Token       string `json:"token"`
	ContentType string `json:"content_type,omitempty"`
	Body        []byte `json:"body,omitempty"`
}

func (s *Server) longPollHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("access-control-allow-origin", "*")
	w.Header().Set("cache-control", "max-age=0, private, must-revalidate")
	if r.Method == http.MethodOptions {
		w.Header().Set("access-control-allow-headers", r.Header.Get("access-control-request-headers"))
		w.Header().Set("access-control-allow-methods", "get, post, options")
		w.Header().Set("access-control-max-age", "3600")
		w.WriteHeader(http.StatusOK)
		return
	}

	token := r.URL.Query().Get("token")
	if session := s.getLongPollSession(token); session != nil {
		if r.Method == http.MethodGet {
			writeLongPollResult(w, s.pollLongPollResult(r.Context(), session))
		} else {
			input, ok := readLongPollInput(w, r)
			if ok {
				writeLongPollResult(w, s.publishLongPollInput(r.Context(), session, r.Header.Get("content-type"), input))
			}
		}
		return
	}
	if owner := s.longPollOwner(token); owner != "" && s.cluster != nil && owner != s.cluster.NodeID() {
		result, err := s.requestRemoteLongPoll(r.Context(), r, owner, token)
		if err == nil && !(r.Method == http.MethodGet && result.Status == http.StatusGone) {
			writeLongPollResult(w, result)
			return
		}
		if r.Method == http.MethodPost {
			writeLongPollResult(w, longPollResult{Status: http.StatusGone})
			return
		}
	}
	if r.Method == http.MethodPost {
		writeLongPollResult(w, longPollResult{Status: http.StatusGone})
		return
	}
	s.newLongPollSession(w, r)
}

func (s *Server) newLongPollSession(w http.ResponseWriter, r *http.Request) {
	t, err := s.tenantForRequest(r)
	if err != nil {
		writeLongPollResult(w, longPollResult{Status: http.StatusForbidden})
		return
	}
	apiKey := r.Header.Get("x-api-key")
	if apiKey == "" {
		apiKey = r.URL.Query().Get("apikey")
	}
	claims, err := auth.VerifyTenant(apiKey, t.JWTSecret, t.JWTJWKS, s.cfg.JWTClaimValidators)
	if err != nil || t.Suspend {
		writeLongPollResult(w, longPollResult{Status: http.StatusForbidden})
		return
	}
	clientID := newClientID()
	if !s.reserveConnection(r.Context(), t.ExternalID, clientID, t.MaxConcurrentUsers) {
		writeLongPollResult(w, longPollResult{Status: http.StatusForbidden})
		return
	}
	headers := map[string]string{}
	for key, values := range r.Header {
		if len(values) > 0 {
			headers[strings.ToLower(key)] = values[0]
		}
	}
	prefix := ""
	if s.cluster != nil {
		prefix = s.cluster.NodeID() + "."
	}
	sessionToken, err := randomLongPollToken(prefix)
	if err != nil {
		s.releaseConnection(clientID)
		writeLongPollResult(w, longPollResult{Status: http.StatusInternalServerError})
		return
	}
	v1 := strings.HasPrefix(r.URL.Query().Get("vsn"), "1.")
	c := newClient(s, clientID, nil, t, apiKey, claims, headers, v1)
	session := &longPollSession{token: sessionToken, client: c}
	session.lastPoll.Store(time.Now().UnixNano())
	s.longPollMu.Lock()
	s.longPoll[sessionToken] = session
	s.longPollMu.Unlock()
	s.register(c)
	writeLongPollResult(w, longPollResult{Status: http.StatusGone, Token: sessionToken, Messages: []string{}})
}

func readLongPollInput(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	input, err := io.ReadAll(io.LimitReader(r.Body, longPollMaximumInput+1))
	if err != nil || len(input) > longPollMaximumInput {
		writeLongPollResult(w, longPollResult{Status: http.StatusBadRequest})
		return nil, false
	}
	return input, true
}

func (s *Server) publishLongPollInput(ctx context.Context, session *longPollSession, _ string, input []byte) longPollResult {
	// Phoenix long-poll decodes one serialized message per POST, including when
	// the request uses application/x-ndjson. It does not split newline-delimited
	// input into multiple channel messages.
	var frame protocol.Frame
	var err error
	trimmed := strings.TrimSpace(string(input))
	if strings.HasPrefix(trimmed, "[") || strings.HasPrefix(trimmed, "{") {
		frame, err = protocol.DecodeText([]byte(trimmed))
	} else {
		var raw []byte
		raw, err = base64.StdEncoding.DecodeString(trimmed)
		if err == nil {
			frame, err = protocol.DecodeBinary(raw)
		}
	}
	if err != nil {
		session.client.server.metric.RecordError(session.client.tenant.ExternalID, "InvalidMessage")
		return longPollResult{Status: http.StatusOK}
	}
	session.client.server.metric.RecordInput(session.client.tenant.ExternalID, len(input))
	session.client.server.metric.RecordEvent(session.client.tenant.ExternalID)
	session.client.handle(ctx, frame)
	return longPollResult{Status: http.StatusOK}
}

func (s *Server) pollLongPollResult(ctx context.Context, session *longPollSession) longPollResult {
	session.pollMu.Lock()
	defer session.pollMu.Unlock()
	session.lastPoll.Store(time.Now().UnixNano())
	messages := make([]string, 0, 8)
	timer := time.NewTimer(longPollWindow)
	defer timer.Stop()
	select {
	case delivery, ok := <-session.client.send:
		if !ok {
			s.removeLongPollSession(session.token, session)
			return longPollResult{Status: http.StatusGone}
		}
		if encoded, ok := encodeLongPollDelivery(session.client.v1, delivery); ok {
			messages = append(messages, encoded)
			session.client.server.metric.RecordOutput(session.client.tenant.ExternalID, len(encoded))
		}
	case <-session.client.done:
		s.removeLongPollSession(session.token, session)
		return longPollResult{Status: http.StatusGone}
	case <-ctx.Done():
		return longPollResult{}
	case <-timer.C:
		return longPollResult{Status: http.StatusNoContent, Token: session.token, Messages: messages}
	}
	for {
		select {
		case delivery, ok := <-session.client.send:
			if !ok {
				s.removeLongPollSession(session.token, session)
				return longPollResult{Status: http.StatusGone}
			}
			if encoded, ok := encodeLongPollDelivery(session.client.v1, delivery); ok {
				messages = append(messages, encoded)
				session.client.server.metric.RecordOutput(session.client.tenant.ExternalID, len(encoded))
			}
		default:
			return longPollResult{Status: http.StatusOK, Token: session.token, Messages: messages}
		}
	}
}

func encodeLongPollDelivery(v1 bool, delivery hub.Delivery) (string, bool) {
	if delivery.Text != nil {
		var raw []byte
		var err error
		if v1 {
			raw, err = protocol.EncodeTextV1(*delivery.Text)
		} else {
			raw, err = protocol.EncodeText(*delivery.Text)
		}
		return string(raw), err == nil
	}
	if len(delivery.Binary) > 0 {
		return base64.StdEncoding.EncodeToString(delivery.Binary), true
	}
	return "", false
}

func (s *Server) requestRemoteLongPoll(ctx context.Context, r *http.Request, owner, token string) (longPollResult, error) {
	request := longPollRPCRequest{Method: r.Method, Token: token, ContentType: r.Header.Get("content-type")}
	if r.Method == http.MethodPost {
		input, err := io.ReadAll(io.LimitReader(r.Body, longPollMaximumInput+1))
		if err != nil || len(input) > longPollMaximumInput {
			return longPollResult{Status: http.StatusBadRequest}, nil
		}
		request.Body = input
	}
	raw, _ := json.Marshal(request)
	requestID := uuid.NewString()
	responses := make(chan longPollResult, 1)
	s.longPollRPCMu.Lock()
	s.longPollRPC[requestID] = responses
	s.longPollRPCMu.Unlock()
	defer func() {
		s.longPollRPCMu.Lock()
		delete(s.longPollRPC, requestID)
		s.longPollRPCMu.Unlock()
	}()
	publishCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	err := s.cluster.Publish(publishCtx, cluster.Event{Kind: "longpoll_request", Event: owner, SenderID: requestID, Payload: raw})
	cancel()
	if err != nil {
		return longPollResult{}, err
	}
	timer := time.NewTimer(longPollWindow + 3*time.Second)
	defer timer.Stop()
	select {
	case response := <-responses:
		return response, nil
	case <-ctx.Done():
		return longPollResult{}, ctx.Err()
	case <-timer.C:
		return longPollResult{}, fmt.Errorf("remote long-poll request timed out")
	}
}

func (s *Server) handleRemoteLongPollRequest(event cluster.Event) {
	var request longPollRPCRequest
	if json.Unmarshal(event.Payload, &request) != nil {
		return
	}
	result := longPollResult{Status: http.StatusGone}
	if session := s.getLongPollSession(request.Token); session != nil {
		if request.Method == http.MethodGet {
			ctx, cancel := context.WithTimeout(context.Background(), longPollWindow+time.Second)
			result = s.pollLongPollResult(ctx, session)
			cancel()
		} else if request.Method == http.MethodPost {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			result = s.publishLongPollInput(ctx, session, request.ContentType, request.Body)
			cancel()
		}
	}
	raw, _ := json.Marshal(result)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.cluster.Publish(ctx, cluster.Event{Kind: "longpoll_response", Event: event.Source, SenderID: event.SenderID, Payload: raw}); err != nil {
		slog.Warn("remote long-poll response failed", "error", err)
	}
}

func (s *Server) deliverRemoteLongPollResponse(event cluster.Event) {
	var result longPollResult
	if json.Unmarshal(event.Payload, &result) != nil {
		return
	}
	s.longPollRPCMu.Lock()
	response := s.longPollRPC[event.SenderID]
	s.longPollRPCMu.Unlock()
	if response != nil {
		select {
		case response <- result:
		default:
		}
	}
}

func (s *Server) longPollOwner(token string) string {
	owner, _, ok := strings.Cut(token, ".")
	if !ok {
		return ""
	}
	if _, err := uuid.Parse(owner); err != nil {
		return ""
	}
	return owner
}

func (s *Server) getLongPollSession(token string) *longPollSession {
	if token == "" {
		return nil
	}
	s.longPollMu.RLock()
	session := s.longPoll[token]
	s.longPollMu.RUnlock()
	if session != nil && !session.client.closed.Load() {
		return session
	}
	if session != nil {
		s.removeLongPollSession(token, session)
	}
	return nil
}

func (s *Server) removeLongPollSession(token string, expected *longPollSession) {
	s.longPollMu.Lock()
	if s.longPoll[token] == expected {
		delete(s.longPoll, token)
	}
	s.longPollMu.Unlock()
}

func (s *Server) cleanLongPollSessions(ctx context.Context) {
	defer close(s.longPollDone)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			var expired []*longPollSession
			s.longPollMu.Lock()
			for token, session := range s.longPoll {
				last := time.Unix(0, session.lastPoll.Load())
				if session.client.closed.Load() || now.Sub(last) > longPollIdleTimeout {
					delete(s.longPoll, token)
					expired = append(expired, session)
				}
			}
			s.longPollMu.Unlock()
			for _, session := range expired {
				session.client.close()
			}
		}
	}
}

func randomLongPollToken(prefix string) (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate long-poll token: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

func writeLongPollResult(w http.ResponseWriter, result longPollResult) {
	if result.Status == 0 {
		return
	}
	w.Header().Set("content-type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	payload := map[string]any{"status": result.Status}
	if result.Token != "" {
		payload["token"] = result.Token
	}
	if result.Messages != nil {
		payload["messages"] = result.Messages
	}
	_ = json.NewEncoder(w).Encode(payload)
}
