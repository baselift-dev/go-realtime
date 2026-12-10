package store

import "testing"

func TestNativeCryptoRoundTrip(t *testing.T) {
	c := newNativeCrypto("1234567890123456")
	for _, plain := range []string{"dev", "postgres", "a 16-byte value!", "数据库密码"} {
		enc, err := c.encrypt(plain)
		if err != nil {
			t.Fatal(err)
		}
		if enc == plain {
			t.Fatal("expected ciphertext")
		}
		got, err := c.decrypt(enc)
		if err != nil {
			t.Fatal(err)
		}
		if got != plain {
			t.Fatalf("got %q want %q", got, plain)
		}
	}
}

func TestNoKeyUsesPlaintextForDevelopment(t *testing.T) {
	c := newNativeCrypto("")
	got, err := c.encrypt("dev")
	if err != nil || got != "dev" {
		t.Fatalf("%q %v", got, err)
	}
}
