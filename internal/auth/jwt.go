package auth

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"time"
	"unicode"

	"github.com/golang-jwt/jwt/v5"
)

type ExpiredError struct {
	SecondsAgo int64
}

func (e *ExpiredError) Error() string { return ErrExpired.Error() }
func (e *ExpiredError) Unwrap() error { return ErrExpired }

var (
	ErrMissingToken   = errors.New("missing api key")
	ErrMalformed      = errors.New("token malformed")
	ErrExpired        = errors.New("token expired")
	ErrSignature      = errors.New("token signature invalid")
	ErrSigner         = errors.New("unable to generate token signer")
	ErrMissingClaims  = errors.New("fields role and exp are required in JWT")
	ErrUnauthorized   = errors.New("unauthorized")
	ErrClaimValidator = errors.New("token claim does not match configured validator")
)

type Claims map[string]any

func TokenFromRequest(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	parts := strings.Fields(auth)
	if len(parts) == 2 && strings.EqualFold(parts[0], "bearer") {
		return parts[1]
	}
	return r.Header.Get("apikey")
}

func AdminTokenFromRequest(r *http.Request) string {
	authorization := r.Header.Get("Authorization")
	if !strings.HasPrefix(authorization, "Bearer ") {
		return ""
	}
	return strings.TrimPrefix(authorization, "Bearer ")
}

func VerifyAdmin(token string, secrets []string, blocklist map[string]struct{}, validators ...map[string]any) (Claims, error) {
	token = cleanTenantToken(token)
	if token == "" {
		return nil, ErrMissingToken
	}
	if _, denied := blocklist[token]; denied {
		return nil, ErrUnauthorized
	}
	for _, secret := range secrets {
		claims, err := verify(token, []byte(secret), true, firstValidators(validators))
		if err == nil {
			return claims, nil
		}
	}
	return nil, ErrUnauthorized
}

func VerifyTenant(token string, secret *string, jwks map[string]any, validators ...map[string]any) (Claims, error) {
	token = cleanTenantToken(token)
	if token == "" {
		return nil, ErrMissingToken
	}
	key, err := tenantVerificationKey(token, secret, jwks)
	if err != nil {
		return nil, err
	}
	return verify(token, key, true, firstValidators(validators))
}

func cleanTenantToken(token string) string {
	if decoded, err := url.PathUnescape(token); err == nil {
		token = decoded
	}
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return -1
		}
		return r
	}, token)
}

func verify(raw string, key any, tenant bool, validators map[string]any) (Claims, error) {
	parsed := jwt.MapClaims{}
	tok, err := jwt.ParseWithClaims(raw, parsed, func(t *jwt.Token) (any, error) {
		switch key.(type) {
		case []byte:
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, ErrUnauthorized
			}
		case *rsa.PublicKey:
			if _, ok := t.Method.(*jwt.SigningMethodRSA); !ok {
				if _, ok := t.Method.(*jwt.SigningMethodRSAPSS); !ok {
					return nil, ErrUnauthorized
				}
			}
		case *ecdsa.PublicKey:
			if _, ok := t.Method.(*jwt.SigningMethodECDSA); !ok {
				return nil, ErrUnauthorized
			}
		case ed25519.PublicKey:
			if _, ok := t.Method.(*nativeEd25519Method); !ok {
				return nil, ErrUnauthorized
			}
		case ed448PublicKey:
			if _, ok := t.Method.(*nativeUnavailableEd448Method); !ok {
				return nil, ErrUnauthorized
			}
		}
		return key, nil
	}, jwt.WithValidMethods([]string{"HS256", "HS384", "HS512", "RS256", "RS384", "RS512", "ES256", "ES384", "ES512", "Ed25519", "Ed448"}))
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			secondsAgo := int64(0)
			if expiresAt, expiresErr := parsed.GetExpirationTime(); expiresErr == nil && expiresAt != nil {
				secondsAgo = time.Now().Unix() - expiresAt.Time.Unix()
				if secondsAgo < 0 {
					secondsAgo = 0
				}
			}
			return nil, &ExpiredError{SecondsAgo: secondsAgo}
		}
		if errors.Is(err, jwt.ErrTokenMalformed) {
			return nil, ErrMalformed
		}
		if errors.Is(err, jwt.ErrSignatureInvalid) {
			return nil, ErrSignature
		}
		return nil, ErrUnauthorized
	}
	if !tok.Valid {
		return nil, ErrUnauthorized
	}
	out := Claims(parsed)
	if tenant {
		if _, ok := out["role"].(string); !ok {
			return nil, ErrMissingClaims
		}
		if _, ok := out["exp"]; !ok {
			return nil, ErrMissingClaims
		}
	}
	for name, expected := range validators {
		if actual, ok := out[name]; !ok || !reflect.DeepEqual(actual, expected) {
			return nil, ErrClaimValidator
		}
	}
	return out, nil
}

func firstValidators(validators []map[string]any) map[string]any {
	if len(validators) == 0 || validators[0] == nil {
		return map[string]any{}
	}
	return validators[0]
}

func tenantVerificationKey(raw string, secret *string, jwks map[string]any) (any, error) {
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		return nil, ErrMalformed
	}
	decodeMap := func(value string) (map[string]any, error) {
		decoded, err := base64.RawURLEncoding.DecodeString(value)
		if err != nil {
			return nil, err
		}
		var out map[string]any
		if err = json.Unmarshal(decoded, &out); err != nil || out == nil {
			return nil, ErrMalformed
		}
		return out, nil
	}
	header, err := decodeMap(parts[0])
	if err != nil {
		return nil, ErrMalformed
	}
	if _, err = decodeMap(parts[1]); err != nil {
		return nil, ErrMalformed
	}
	alg, _ := header["alg"].(string)
	kid, hasKid := header["kid"].(string)
	switch alg {
	case "HS256", "HS384", "HS512":
		if hasKid {
			if jwk := findJWK(jwks, kid, "oct"); jwk != nil {
				key, parseErr := parseJWK(jwk)
				if parseErr != nil {
					return nil, ErrSigner
				}
				return key, nil
			}
		}
		// Native Realtime deliberately falls back to jwt_secret only for the HS
		// family when no matching oct JWK exists.
		if secret != nil {
			return []byte(*secret), nil
		}
	case "RS256", "RS384", "RS512":
		if hasKid {
			if jwk := findJWK(jwks, kid, "RSA"); jwk != nil {
				key, parseErr := parseJWK(jwk)
				if parseErr == nil {
					return key, nil
				}
			}
		}
	case "ES256", "ES384", "ES512":
		if hasKid {
			if jwk := findJWK(jwks, kid, "EC"); jwk != nil {
				key, parseErr := parseJWK(jwk)
				if parseErr == nil {
					return key, nil
				}
			}
		}
	case "Ed25519", "Ed448":
		if hasKid {
			if jwk := findJWK(jwks, kid, "OKP"); jwk != nil {
				key, parseErr := parseJWK(jwk)
				if parseErr == nil {
					return key, nil
				}
			}
		}
	}
	return nil, ErrSigner
}

func findJWK(jwks map[string]any, kid, kty string) map[string]any {
	rawKeys, _ := jwks["keys"].([]any)
	for _, raw := range rawKeys {
		key, ok := raw.(map[string]any)
		if ok && key["kid"] == kid && key["kty"] == kty {
			return key
		}
	}
	return nil
}

func parseJWK(m map[string]any) (any, error) {
	b64 := func(name string) ([]byte, error) {
		s, _ := m[name].(string)
		return base64.RawURLEncoding.DecodeString(s)
	}
	switch m["kty"] {
	case "RSA":
		nb, err := b64("n")
		if err != nil {
			return nil, err
		}
		eb, err := b64("e")
		if err != nil {
			return nil, err
		}
		e := 0
		for _, b := range eb {
			e = e<<8 + int(b)
		}
		if len(nb) == 0 || e < 2 {
			return nil, fmt.Errorf("invalid RSA key")
		}
		return &rsa.PublicKey{N: new(big.Int).SetBytes(nb), E: e}, nil
	case "EC":
		xb, err := b64("x")
		if err != nil {
			return nil, err
		}
		yb, err := b64("y")
		if err != nil {
			return nil, err
		}
		var curve elliptic.Curve
		switch m["crv"] {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return nil, fmt.Errorf("unsupported EC curve")
		}
		x, y := new(big.Int).SetBytes(xb), new(big.Int).SetBytes(yb)
		if !curve.IsOnCurve(x, y) {
			return nil, fmt.Errorf("invalid EC point")
		}
		return &ecdsa.PublicKey{Curve: curve, X: x, Y: y}, nil
	case "OKP":
		x, err := b64("x")
		if err != nil {
			return nil, err
		}
		switch m["crv"] {
		case "Ed25519":
			if len(x) != ed25519.PublicKeySize {
				return nil, fmt.Errorf("invalid Ed25519 key")
			}
			return ed25519.PublicKey(x), nil
		case "Ed448":
			if len(x) != ed448PublicKeySize {
				return nil, fmt.Errorf("invalid Ed448 key")
			}
			return ed448PublicKey(x), nil
		default:
			return nil, fmt.Errorf("unsupported OKP curve")
		}
	case "oct":
		return b64("k")
	default:
		return nil, fmt.Errorf("unsupported jwk")
	}
}

func MarshalClaims(c Claims) string { b, _ := json.Marshal(c); return string(b) }
