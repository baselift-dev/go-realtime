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

	"github.com/golang-jwt/jwt/v5"
)

const adminSecret = "super-secret-jwt-token-with-at-least-32-characters-long"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "OTEL E2E FAILED:", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	base := env("REALTIME_URL", "http://localhost:14500")
	receiver := env("OTEL_RECEIVER_URL", "http://localhost:18081")
	if err := waitOK(ctx, base+"/healthcheck"); err != nil {
		return err
	}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"role": "authenticated", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(adminSecret))
	if err != nil {
		return err
	}
	body, _ := json.Marshal(map[string]any{"tenant": map[string]any{
		"external_id": "otel-tenant", "jwt_secret": "dev-secret", "extensions": []any{},
	}})
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/tenants", bytes.NewReader(body))
	request.Header.Set("authorization", "Bearer "+token)
	request.Header.Set("content-type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	raw, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusCreated {
		return fmt.Errorf("tenant seed status=%d body=%s", response.StatusCode, raw)
	}
	request, _ = http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/ping", nil)
	request.Host = "otel-tenant.localhost:14500"
	request.Header.Set("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	request.Header.Set("baggage", "request-id=otel-baggage-request-1")
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	raw, _ = io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK || response.Header.Get("x-request-id") != "otel-baggage-request-1" {
		return fmt.Errorf("traced ping status=%d request_id=%q body=%s", response.StatusCode, response.Header.Get("x-request-id"), raw)
	}
	for {
		request, _ = http.NewRequestWithContext(ctx, http.MethodGet, receiver+"/ready", nil)
		response, err = http.DefaultClient.Do(request)
		if err == nil {
			raw, _ = io.ReadAll(response.Body)
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				fmt.Printf("OTEL E2E PASS: %s", raw)
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("collector did not validate trace: %s", raw)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func waitOK(ctx context.Context, endpoint string) error {
	for {
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		response, err := http.DefaultClient.Do(request)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("endpoint did not become ready: %s", endpoint)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
