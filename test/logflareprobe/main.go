package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
)

const adminSecret = "super-secret-jwt-token-with-at-least-32-characters-long"

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "LOGFLARE PROBE FAILED:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	base := "http://localhost:14501"
	admin, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"role": "authenticated", "exp": time.Now().Add(time.Hour).Unix()}).SignedString([]byte(adminSecret))
	body, _ := json.Marshal(map[string]any{"tenant": map[string]any{"external_id": "logflare-tenant", "jwt_secret": "dev-secret", "max_events_per_second": 1000, "max_concurrent_users": 100, "extensions": []any{}}})
	for {
		request, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/tenants", bytes.NewReader(body))
		request.Header.Set("authorization", "Bearer "+admin)
		request.Header.Set("content-type", "application/json")
		response, err := http.DefaultClient.Do(request)
		if err == nil {
			raw, _ := io.ReadAll(response.Body)
			response.Body.Close()
			if response.StatusCode == http.StatusOK || response.StatusCode == http.StatusCreated {
				break
			}
			return fmt.Errorf("tenant seed status=%d body=%s", response.StatusCode, raw)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	token, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"role": "service_role", "sub": "logflare-probe", "exp": time.Now().Add(time.Hour).Unix()}).SignedString([]byte("dev-secret"))
	conn, _, err := websocket.Dial(ctx, "ws://logflare-tenant.localhost:14501/socket/websocket?vsn=2.0.0&apikey="+token, nil)
	if err != nil {
		return err
	}
	defer conn.CloseNow()
	join, _ := json.Marshal([]any{"1", "1", "realtime:billing", "phx_join", map[string]any{"config": map[string]any{"broadcast": map[string]any{"ack": true, "self": true}, "presence": map[string]any{"enabled": false}, "postgres_changes": []any{}}, "access_token": token}})
	if err := conn.Write(ctx, websocket.MessageText, join); err != nil {
		return err
	}
	if _, _, err := conn.Read(ctx); err != nil {
		return err
	}
	broadcast, _ := json.Marshal([]any{"1", "2", "realtime:billing", "broadcast", map[string]any{"event": "probe", "payload": map[string]any{"ok": true}, "type": "broadcast"}})
	if err := conn.Write(ctx, websocket.MessageText, broadcast); err != nil {
		return err
	}
	deadline := time.NewTimer(7 * time.Second)
	defer deadline.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-deadline.C:
		return nil
	}
}
