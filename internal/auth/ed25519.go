package auth

import (
	"crypto/ed25519"

	"github.com/golang-jwt/jwt/v5"
)

// nativeEd25519Method implements the algorithm label emitted by the pinned
// native Joken signer. RFC 8037 commonly uses "EdDSA", but Realtime v2.111.1
// selects OKP keys using the literal "Ed25519" header value.
type nativeEd25519Method struct{}

func (*nativeEd25519Method) Alg() string { return "Ed25519" }

func (*nativeEd25519Method) Verify(signingString string, signature []byte, key any) error {
	publicKey, ok := key.(ed25519.PublicKey)
	if !ok || len(publicKey) != ed25519.PublicKeySize {
		return jwt.ErrInvalidKeyType
	}
	if !ed25519.Verify(publicKey, []byte(signingString), signature) {
		return jwt.ErrSignatureInvalid
	}
	return nil
}

func (*nativeEd25519Method) Sign(signingString string, key any) ([]byte, error) {
	privateKey, ok := key.(ed25519.PrivateKey)
	if !ok || len(privateKey) != ed25519.PrivateKeySize {
		return nil, jwt.ErrInvalidKeyType
	}
	return ed25519.Sign(privateKey, []byte(signingString)), nil
}

func init() {
	jwt.RegisterSigningMethod("Ed25519", func() jwt.SigningMethod { return &nativeEd25519Method{} })
}
