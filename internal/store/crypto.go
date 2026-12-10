package store

import (
	"bytes"
	"crypto/aes"
	"encoding/base64"
	"fmt"
)

// nativeCrypto implements Realtime.Crypto's AES-128-ECB plus PKCS#7 format so
// a Go instance can read control rows created by the reference service.
type nativeCrypto struct{ key []byte }

func newNativeCrypto(key string) nativeCrypto { return nativeCrypto{key: []byte(key)} }

func (c nativeCrypto) encrypt(text string) (string, error) {
	if len(c.key) == 0 {
		return text, nil
	}
	block, err := aes.NewCipher(c.key)
	if err != nil {
		return "", err
	}
	pad := aes.BlockSize - len(text)%aes.BlockSize
	plain := append([]byte(text), bytes.Repeat([]byte{byte(pad)}, pad)...)
	out := make([]byte, len(plain))
	for off := 0; off < len(plain); off += aes.BlockSize {
		block.Encrypt(out[off:off+aes.BlockSize], plain[off:off+aes.BlockSize])
	}
	return base64.StdEncoding.EncodeToString(out), nil
}

func (c nativeCrypto) decrypt(text string) (string, error) {
	if len(c.key) == 0 {
		return text, nil
	}
	ciphertext, err := base64.StdEncoding.DecodeString(text)
	if err != nil || len(ciphertext) == 0 || len(ciphertext)%aes.BlockSize != 0 {
		return "", fmt.Errorf("invalid native ciphertext")
	}
	block, err := aes.NewCipher(c.key)
	if err != nil {
		return "", err
	}
	out := make([]byte, len(ciphertext))
	for off := 0; off < len(ciphertext); off += aes.BlockSize {
		block.Decrypt(out[off:off+aes.BlockSize], ciphertext[off:off+aes.BlockSize])
	}
	pad := int(out[len(out)-1])
	if pad < 1 || pad > aes.BlockSize || pad > len(out) {
		return "", fmt.Errorf("invalid native padding")
	}
	for _, b := range out[len(out)-pad:] {
		if int(b) != pad {
			return "", fmt.Errorf("invalid native padding")
		}
	}
	return string(out[:len(out)-pad]), nil
}
