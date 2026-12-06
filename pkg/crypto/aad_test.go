// Package crypto 验证显式密钥AAD认证且不改变历史字段加密行为。
package crypto

import (
	"bytes"
	"testing"
)

func TestAADAuthentication(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	aad := []byte("tenant:shop|product:1|sku:2")
	c, err := EncryptAAD(key, []byte("synthetic-only"), aad)
	if err != nil {
		t.Fatal(err)
	}
	d, err := DecryptAAD(key, c, aad)
	if err != nil || string(d) != "synthetic-only" {
		t.Fatal("round trip")
	}
	c2, _ := EncryptAAD(key, []byte("synthetic-only"), aad)
	if bytes.Equal(c, c2) {
		t.Fatal("nonce reused")
	}
	for _, test := range []struct{ k, c, a []byte }{{key, c, []byte("other-tenant")}, {bytes.Repeat([]byte{9}, 32), c, aad}, {key, c[:10], aad}, {key, append(append([]byte{}, c[:len(c)-1]...), c[len(c)-1]^1), aad}} {
		if p, e := DecryptAAD(test.k, test.c, test.a); e == nil || p != nil {
			t.Fatal("unauthenticated plaintext")
		}
	}
	if _, e := EncryptAAD(nil, []byte("x"), aad); e == nil {
		t.Fatal("missing key")
	}
	if e := SetGlobalKey("aad-test-explicit-global-key"); e != nil {
		t.Fatal(e)
	}
	legacy, e := Encrypt("legacy-test")
	if e != nil {
		t.Fatal(e)
	}
	if p, e := Decrypt(legacy); e != nil || p != "legacy-test" {
		t.Fatal("legacy regression")
	}
}
