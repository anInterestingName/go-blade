// Package inventory 验证重启密钥、AAD隔离与无明文导入预览。
package inventory

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
)

func testKeys(t *testing.T) *Keyring {
	t.Helper()
	k, e := NewKeyring("k1", map[string]string{"k1": base64.StdEncoding.EncodeToString([]byte(strings.Repeat("a", 32)))}, base64.StdEncoding.EncodeToString([]byte(strings.Repeat("b", 32))))
	if e != nil {
		t.Fatal(e)
	}
	return k
}

// TestPersistentKeyringAADAndIndex 验证重启、错误密钥、归属挪用与稳定索引。
func TestPersistentKeyringAADAndIndex(t *testing.T) {
	k := testKeys(t)
	card, e := k.Encrypt("shop", 10, 20, "synthetic-secret")
	if e != nil {
		t.Fatal(e)
	}
	card.TenantID = "shop"
	restarted := testKeys(t)
	p, e := restarted.Decrypt("shop", 10, card)
	if e != nil || p != "synthetic-secret" {
		t.Fatal("restart decryption")
	}
	if _, e := k.Decrypt("other", 10, card); e == nil {
		t.Fatal("tenant replay")
	}
	if _, e := k.Decrypt("shop", 11, card); e == nil {
		t.Fatal("product replay")
	}
	card.SKUID = 21
	if _, e := k.Decrypt("shop", 10, card); e == nil {
		t.Fatal("sku replay")
	}
	card.SKUID = 20
	card.KeyVersion = "lost"
	if _, e := k.Decrypt("shop", 10, card); e == nil {
		t.Fatal("lost key")
	}
	if k.Hash("shop", 20, "A") == k.Hash("shop", 20, "a") || k.Hash("shop", 20, "A") == k.Hash("other", 20, "A") {
		t.Fatal("index isolation")
	}
	if _, e := NewKeyring("", nil, ""); e == nil {
		t.Fatal("ephemeral key fallback")
	}
}

// TestNormalizationAndSafeCSV 验证BOM、ASCII空白、大小写和错误不回显。
func TestNormalizationAndSafeCSV(t *testing.T) {
	n, p, e := normalize(context.Background(), []string{" \tAlpha\r\n", "alpha", "Alpha", " ", "a\x00b", strings.Repeat("a", 513), string([]byte{255})})
	if e != nil || p.Valid || p.ErrorCount != 5 || n[0] != "Alpha" {
		t.Fatal("normalization rules")
	}
	for _, issue := range p.Errors {
		if strings.Contains(issue.Message, "Alpha") {
			t.Fatal("preview leaked content")
		}
	}
	rows, e := ReadCSV(context.Background(), strings.NewReader("\xef\xbb\xbf卡密\r\nSynthetic-A\r\nSynthetic-B\r\n"))
	if e != nil || len(rows) != 2 {
		t.Fatal("BOM CSV")
	}
	if _, _, e := normalize(context.Background(), make([]string, 5001)); e == nil {
		t.Fatal("batch limit")
	}
}
