package auth

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"errors"
	"math/big"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func token(t *testing.T, secret string, claims jwt.MapClaims) string {
	t.Helper()
	v, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestTenantJWTExpiredErrorRetainsAge(t *testing.T) {
	secret := "dev"
	raw := token(t, secret, jwt.MapClaims{"role": "authenticated", "exp": time.Now().Add(-5 * time.Second).Unix()})
	_, err := VerifyTenant(raw, &secret, nil)
	if !errors.Is(err, ErrExpired) {
		t.Fatalf("expected ErrExpired, got %v", err)
	}
	var expired *ExpiredError
	if !errors.As(err, &expired) || expired.SecondsAgo < 4 || expired.SecondsAgo > 7 {
		t.Fatalf("unexpected expiration detail: %#v", expired)
	}
}

func TestTenantJWTDistinguishesMalformedAndSignatureErrors(t *testing.T) {
	secret := "dev"
	if _, err := VerifyTenant("not-a-jwt", &secret, nil); !errors.Is(err, ErrMalformed) {
		t.Fatalf("expected malformed token, got %v", err)
	}
	raw := token(t, "wrong", jwt.MapClaims{"role": "authenticated", "exp": time.Now().Add(time.Hour).Unix()})
	if _, err := VerifyTenant(raw, &secret, nil); !errors.Is(err, ErrSignature) {
		t.Fatalf("expected signature error, got %v", err)
	}
}

func TestTenantJWTRequiresRoleAndExpiration(t *testing.T) {
	secret := "dev"
	valid := token(t, secret, jwt.MapClaims{"role": "authenticated", "sub": "u", "exp": time.Now().Add(time.Hour).Unix()})
	claims, err := VerifyTenant(valid, &secret, nil)
	if err != nil || claims["role"] != "authenticated" {
		t.Fatalf("%v %#v", err, claims)
	}
	missing := token(t, secret, jwt.MapClaims{"sub": "u", "exp": time.Now().Add(time.Hour).Unix()})
	if _, err := VerifyTenant(missing, &secret, nil); err != ErrMissingClaims {
		t.Fatalf("got %v", err)
	}
}

func TestTenantJWTCleansWhitespaceAndURIEscapesLikeNative(t *testing.T) {
	secret := "dev"
	raw := token(t, secret, jwt.MapClaims{"role": "authenticated", "exp": time.Now().Add(time.Hour).Unix()})
	decorated := "\n" + raw[:8] + "%20" + raw[8:] + "\t"
	if _, err := VerifyTenant(decorated, &secret, nil); err != nil {
		t.Fatalf("native-style cleaned token was rejected: %v", err)
	}
}

func TestTenantJWTSelectsExactHMACJWKBeforeSecretFallback(t *testing.T) {
	tenantSecret, jwkSecret := "tenant-secret", "jwk-secret"
	jwks := map[string]any{"keys": []any{map[string]any{
		"kty": "oct", "kid": "key-1", "k": base64.RawURLEncoding.EncodeToString([]byte(jwkSecret)),
	}}}
	claims := jwt.MapClaims{"role": "authenticated", "exp": time.Now().Add(time.Hour).Unix()}
	sign := func(secret, kid string) string {
		t.Helper()
		token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
		token.Header["kid"] = kid
		raw, err := token.SignedString([]byte(secret))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if _, err := VerifyTenant(sign(tenantSecret, "key-1"), &tenantSecret, jwks); !errors.Is(err, ErrSignature) {
		t.Fatalf("matching oct kid must not bypass its key via tenant secret: %v", err)
	}
	if _, err := VerifyTenant(sign(jwkSecret, "key-1"), &tenantSecret, jwks); err != nil {
		t.Fatalf("matching oct JWK rejected: %v", err)
	}
	if _, err := VerifyTenant(sign(tenantSecret, "missing"), &tenantSecret, jwks); err != nil {
		t.Fatalf("HS token without a matching oct JWK must fall back to tenant secret: %v", err)
	}
}

func TestTenantJWTRequiresExactAsymmetricKidAndRejectsPS(t *testing.T) {
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	public := &privateKey.PublicKey
	jwks := map[string]any{"keys": []any{map[string]any{
		"kty": "RSA", "kid": "rsa-1",
		"n": base64.RawURLEncoding.EncodeToString(public.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(public.E)).Bytes()),
	}}}
	claims := jwt.MapClaims{"role": "authenticated", "exp": time.Now().Add(time.Hour).Unix()}
	sign := func(method jwt.SigningMethod, kid string) string {
		t.Helper()
		token := jwt.NewWithClaims(method, claims)
		token.Header["kid"] = kid
		raw, signErr := token.SignedString(privateKey)
		if signErr != nil {
			t.Fatal(signErr)
		}
		return raw
	}
	secret := "tenant-secret"
	if _, err = VerifyTenant(sign(jwt.SigningMethodRS256, "rsa-1"), &secret, jwks); err != nil {
		t.Fatalf("matching RSA JWK rejected: %v", err)
	}
	if _, err = VerifyTenant(sign(jwt.SigningMethodRS256, "wrong-kid"), &secret, jwks); !errors.Is(err, ErrSigner) {
		t.Fatalf("RSA token with wrong kid accepted or misclassified: %v", err)
	}
	if _, err = VerifyTenant(sign(jwt.SigningMethodPS256, "rsa-1"), &secret, jwks); !errors.Is(err, ErrSigner) {
		t.Fatalf("native-unsupported PS256 token accepted or misclassified: %v", err)
	}
}

func TestTenantJWTSupportsNativeEd25519AlgorithmLabel(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwks := map[string]any{"keys": []any{map[string]any{
		"kty": "OKP", "crv": "Ed25519", "kid": "ed-1",
		"x": base64.RawURLEncoding.EncodeToString(publicKey),
	}}}
	method := jwt.GetSigningMethod("Ed25519")
	if method == nil {
		t.Fatal("native Ed25519 signing method was not registered")
	}
	claims := jwt.MapClaims{"role": "authenticated", "exp": time.Now().Add(time.Hour).Unix()}
	token := jwt.NewWithClaims(method, claims)
	token.Header["kid"] = "ed-1"
	raw, err := token.SignedString(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	secret := "tenant-secret"
	if _, err = VerifyTenant(raw, &secret, jwks); err != nil {
		t.Fatalf("native Ed25519 token rejected: %v", err)
	}
	token.Header["kid"] = "wrong-ed"
	raw, err = token.SignedString(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = VerifyTenant(raw, &secret, jwks); !errors.Is(err, ErrSigner) {
		t.Fatalf("Ed25519 token with wrong kid accepted or misclassified: %v", err)
	}
}

func TestTenantJWTMatchesPinnedNativeUnavailableEd448(t *testing.T) {
	publicKey := "4HWKMyZ5OaOU-1zLIC7oUc68LonJGsEoniv83f2f-fxWlLD1adf36doW4c3pMBsp9IEos8vRFoWA"
	validRFC8032Token := "eyJhbGciOiJFZDQ0OCIsImtpZCI6ImludGVyb3AiLCJ0eXAiOiJKV1QifQ.eyJyb2xlIjoiYXV0aGVudGljYXRlZCIsImlhdCI6MTcwMDAwMDAwMCwiZXhwIjo0MTAyNDQ0ODAwfQ.kbZokQVhlLv9COLXnMZNqEM_BmgcsSrw4K1un6g7C62ZlxuDaBjQRuU4aYq3UqDRGgfHemXxFXqAvNr6Eny--12D_ey8Q9_3VszvIrJikJV4oi-UrjbymmW_F6QjVIr10Vk8Dq4Ig3QgqKKTnI4hFAkA"
	jwks := map[string]any{"keys": []any{map[string]any{
		"kty": "OKP", "crv": "Ed448", "kid": "interop", "x": publicKey,
	}}}
	secret := "tenant-secret"
	if _, err := VerifyTenant(validRFC8032Token, &secret, jwks); !errors.Is(err, ErrSignature) {
		t.Fatalf("pinned native-compatible Ed448 result = %v, want signature error", err)
	}
}

func TestAdminJWTSecretRotationAndBlocklist(t *testing.T) {
	raw := token(t, "next", jwt.MapClaims{"role": "authenticated", "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix()})
	if _, err := VerifyAdmin(raw, []string{"old", "next"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyAdmin(raw, []string{"next"}, map[string]struct{}{raw: {}}); err != ErrUnauthorized {
		t.Fatalf("got %v", err)
	}
	missingClaims := token(t, "next", jwt.MapClaims{"iat": time.Now().Unix()})
	if _, err := VerifyAdmin(missingClaims, []string{"next"}, nil); err != ErrUnauthorized {
		t.Fatalf("admin token without role/exp must be rejected, got %v", err)
	}
}

func TestAdminTokenRequiresExactBearerHeader(t *testing.T) {
	request := httptest.NewRequest("GET", "/api/tenants", nil)
	request.Header.Set("apikey", "token")
	if got := AdminTokenFromRequest(request); got != "" {
		t.Fatalf("apikey accepted for Admin: %q", got)
	}
	request.Header.Set("Authorization", "bearer token")
	if got := AdminTokenFromRequest(request); got != "" {
		t.Fatalf("lowercase bearer accepted for Admin: %q", got)
	}
	request.Header.Set("Authorization", "Bearer token")
	if got := AdminTokenFromRequest(request); got != "token" {
		t.Fatalf("exact bearer token = %q", got)
	}
}

func TestAdminJWTCleansWhitespaceAndURIEscapesLikeNative(t *testing.T) {
	secret := "dev"
	raw := token(t, secret, jwt.MapClaims{"role": "authenticated", "exp": time.Now().Add(time.Hour).Unix()})
	decorated := raw[:8] + "%20" + raw[8:]
	if _, err := VerifyAdmin(decorated, []string{secret}, nil); err != nil {
		t.Fatalf("native-style cleaned Admin token was rejected: %v", err)
	}
}

func TestConfiguredClaimValidators(t *testing.T) {
	secret := "dev"
	raw := token(t, secret, jwt.MapClaims{"role": "authenticated", "aud": "project", "tier": 2, "exp": time.Now().Add(time.Hour).Unix()})
	if _, err := VerifyTenant(raw, &secret, nil, map[string]any{"aud": "project", "tier": float64(2)}); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyTenant(raw, &secret, nil, map[string]any{"aud": "other"}); err != ErrClaimValidator {
		t.Fatalf("got %v", err)
	}
}
