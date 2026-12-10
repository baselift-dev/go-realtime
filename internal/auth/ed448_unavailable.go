package auth

import "github.com/golang-jwt/jwt/v5"

// The pinned official v2.111.1 image recognizes the Ed448 algorithm and a
// matching OKP JWK, but its JOSE runtime returns operation_not_supported and
// surfaces JwtSignatureError for a valid RFC 8032 signature. Keep that
// black-box contract instead of advertising a capability the baseline lacks.
type nativeUnavailableEd448Method struct{}

type ed448PublicKey []byte

const ed448PublicKeySize = 57

func (*nativeUnavailableEd448Method) Alg() string { return "Ed448" }

func (*nativeUnavailableEd448Method) Verify(_ string, _ []byte, key any) error {
	publicKey, ok := key.(ed448PublicKey)
	if !ok || len(publicKey) != ed448PublicKeySize {
		return jwt.ErrInvalidKeyType
	}
	return jwt.ErrSignatureInvalid
}

func (*nativeUnavailableEd448Method) Sign(_ string, _ any) ([]byte, error) {
	return nil, jwt.ErrInvalidKeyType
}

func init() {
	jwt.RegisterSigningMethod("Ed448", func() jwt.SigningMethod { return &nativeUnavailableEd448Method{} })
}
