package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestCloudflareAccessServiceAndUserIdentity(t *testing.T) {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	var identityCalls atomic.Int32
	var issuer string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/certs":
			_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]any{
				"kty": "RSA", "kid": "cf-key",
				"n": base64.RawURLEncoding.EncodeToString(privateKey.PublicKey.N.Bytes()),
				"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(privateKey.PublicKey.E)).Bytes()),
			}}})
		case "/identity":
			identityCalls.Add(1)
			if cookie, cookieErr := r.Cookie("CF_Authorization"); cookieErr != nil || cookie.Value == "" {
				t.Fatalf("identity cookie = %#v, err=%v", cookie, cookieErr)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"email": "user@example.com"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	issuer = server.URL
	access := newCloudflareAccess(issuer, server.URL+"/certs", server.URL+"/identity", server.Client())
	sign := func(claims jwt.MapClaims) string {
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		token.Header["kid"] = "cf-key"
		raw, signErr := token.SignedString(privateKey)
		if signErr != nil {
			t.Fatal(signErr)
		}
		return raw
	}
	common := jwt.MapClaims{"iss": issuer, "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(), "sub": "user"}
	user := sign(common)
	if err = access.Authenticate(context.Background(), user); err != nil || identityCalls.Load() != 1 {
		t.Fatalf("user identity auth: calls=%d err=%v", identityCalls.Load(), err)
	}
	service := sign(jwt.MapClaims{"iss": issuer, "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(), "sub": "service", "aud": []string{"app"}, "common_name": "client", "type": "app"})
	if err = access.Authenticate(context.Background(), service); err != nil || identityCalls.Load() != 1 {
		t.Fatalf("service-token auth: calls=%d err=%v", identityCalls.Load(), err)
	}
	expiredService := sign(jwt.MapClaims{"iss": issuer, "exp": time.Now().Add(-time.Minute).Unix(), "iat": time.Now().Add(-time.Hour).Unix(), "sub": "service", "aud": []string{"app"}, "common_name": "client", "type": "app"})
	if err = access.Authenticate(context.Background(), expiredService); !errors.Is(err, ErrCloudflareAccessDenied) || identityCalls.Load() != 1 {
		t.Fatalf("expired service token: calls=%d err=%v", identityCalls.Load(), err)
	}
	expiredUser := sign(jwt.MapClaims{"iss": issuer, "exp": time.Now().Add(-time.Minute).Unix(), "iat": time.Now().Add(-time.Hour).Unix(), "sub": "user"})
	if err = access.Authenticate(context.Background(), expiredUser); !errors.Is(err, ErrCloudflareAccessDenied) || identityCalls.Load() != 1 {
		t.Fatalf("expired user token: calls=%d err=%v", identityCalls.Load(), err)
	}
	badIssuer := sign(jwt.MapClaims{"iss": "https://wrong.example", "exp": time.Now().Add(time.Hour).Unix()})
	if err = access.Authenticate(context.Background(), badIssuer); !errors.Is(err, ErrCloudflareAccessDenied) {
		t.Fatalf("bad issuer error = %v", err)
	}
}
