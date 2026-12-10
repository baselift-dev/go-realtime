package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var ErrCloudflareAccessDenied = errors.New("cloudflare access denied")

type CloudflareAccess struct {
	issuer      string
	certsURL    string
	identityURL string
	client      *http.Client

	mu        sync.Mutex
	keys      []map[string]any
	refreshed time.Time
}

func NewCloudflareAccess(teamDomain string) *CloudflareAccess {
	base := "https://" + strings.TrimSpace(teamDomain) + ".cloudflareaccess.com"
	return newCloudflareAccess(base, base+"/cdn-cgi/access/certs", base+"/cdn-cgi/access/get-identity", &http.Client{Timeout: 10 * time.Second})
}

func newCloudflareAccess(issuer, certsURL, identityURL string, client *http.Client) *CloudflareAccess {
	return &CloudflareAccess{issuer: issuer, certsURL: certsURL, identityURL: identityURL, client: client}
}

func (a *CloudflareAccess) Authenticate(ctx context.Context, assertion string) error {
	if strings.TrimSpace(assertion) == "" {
		return ErrCloudflareAccessDenied
	}
	keys, err := a.currentKeys(ctx)
	if err != nil {
		return err
	}
	claims, err := verifyCloudflareAssertion(assertion, keys)
	if err != nil || claims["iss"] != a.issuer {
		return ErrCloudflareAccessDenied
	}
	if cloudflareServiceToken(claims) {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.identityURL, nil)
	if err != nil {
		return fmt.Errorf("cloudflare identity request: %w", err)
	}
	req.AddCookie(&http.Cookie{Name: "CF_Authorization", Value: assertion})
	response, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("cloudflare identity request: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return ErrCloudflareAccessDenied
	}
	return nil
}

func (a *CloudflareAccess) currentKeys(ctx context.Context) ([]map[string]any, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.keys) > 0 && time.Since(a.refreshed) < 24*time.Hour {
		return a.keys, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.certsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("cloudflare certs request: %w", err)
	}
	response, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("cloudflare certs request: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("cloudflare certs response: status %d", response.StatusCode)
	}
	var document struct {
		Keys []map[string]any `json:"keys"`
	}
	if err = json.NewDecoder(response.Body).Decode(&document); err != nil || len(document.Keys) == 0 {
		return nil, fmt.Errorf("cloudflare certs response: invalid JWKS")
	}
	a.keys = document.Keys
	a.refreshed = time.Now()
	return a.keys, nil
}

func verifyCloudflareAssertion(assertion string, keys []map[string]any) (Claims, error) {
	for _, rawKey := range keys {
		key, err := parseJWK(rawKey)
		if err != nil {
			continue
		}
		claims := jwt.MapClaims{}
		token, err := jwt.ParseWithClaims(assertion, claims, func(token *jwt.Token) (any, error) {
			switch key.(type) {
			case *rsa.PublicKey:
				if _, ok := token.Method.(*jwt.SigningMethodRSA); !ok {
					if _, ok = token.Method.(*jwt.SigningMethodRSAPSS); !ok {
						return nil, jwt.ErrInvalidKeyType
					}
				}
			case *ecdsa.PublicKey:
				if _, ok := token.Method.(*jwt.SigningMethodECDSA); !ok {
					return nil, jwt.ErrInvalidKeyType
				}
			default:
				return nil, jwt.ErrInvalidKeyType
			}
			return key, nil
		})
		if err == nil && token.Valid {
			return Claims(claims), nil
		}
	}
	return nil, ErrCloudflareAccessDenied
}

func cloudflareServiceToken(claims Claims) bool {
	for _, field := range []string{"aud", "common_name", "exp", "iat", "iss", "sub", "type"} {
		if _, ok := claims[field]; !ok {
			return false
		}
	}
	return true
}
