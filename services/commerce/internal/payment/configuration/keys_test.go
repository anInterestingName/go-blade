// Package configuration 验证支付凭据的加密及身份绑定。
package configuration

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestPaymentKeyringAAD 验证密钥轮换后旧凭据可解密，换租户、商户、渠道和版本都失败。
func TestPaymentKeyringAAD(t *testing.T) {
	key := func(marker byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{marker}, 32)) }
	file := filepath.Join(t.TempDir(), "payment-keys.yaml")
	require.NoError(t, os.WriteFile(file, []byte("Active: k1\nKeys:\n  k1: "+key(1)+"\n"), 0600))
	initial, err := LoadKeyring(file)
	require.NoError(t, err)
	row := credentialRecord{TenantID: "shop", MerchantID: 1, Channel: "ALIPAY", Version: 2}
	fields := map[string]string{"private_key": "private-fixture-credential"}
	require.NoError(t, initial.seal(&row, fields))
	require.NotContains(t, string(row.Ciphertext), fields["private_key"])
	other := row
	require.NoError(t, initial.seal(&other, fields))
	require.NotEqual(t, row.Ciphertext, other.Ciphertext)
	rotated, err := newKeyring("k2", map[string]string{"k1": key(1), "k2": key(2)})
	require.NoError(t, err)
	recovered, err := rotated.open(row)
	require.NoError(t, err)
	require.Equal(t, fields, recovered)
	for _, modify := range []func(*credentialRecord){
		func(r *credentialRecord) { r.TenantID = "other" },
		func(r *credentialRecord) { r.MerchantID++ },
		func(r *credentialRecord) { r.Channel = "ALLINPAY" },
		func(r *credentialRecord) { r.Version++ },
		func(r *credentialRecord) { r.KeyID = "k2" },
	} {
		changed := row
		modify(&changed)
		_, err := rotated.open(changed)
		require.Error(t, err)
	}
}

// TestLoadKeyringNegative 验证密钥环文件缺失、格式错误、非 32 字节及非法标识均被拒绝。
func TestLoadKeyringNegative(t *testing.T) {
	ring, err := LoadKeyring("")
	require.NoError(t, err)
	require.Nil(t, ring)

	_, err = LoadKeyring(filepath.Join(t.TempDir(), "missing.yaml"))
	require.Error(t, err)

	validKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	shortKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 16))
	longKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 33))
	cases := []struct {
		name string
		yaml string
	}{
		{name: "非法YAML", yaml: "Active: [unclosed"},
		{name: "缺少Active", yaml: "Keys:\n  k1: " + validKey + "\n"},
		{name: "Active不在Keys中", yaml: "Active: k2\nKeys:\n  k1: " + validKey + "\n"},
		{name: "非法Active标识", yaml: "Active: bad/id\nKeys:\n  bad/id: " + validKey + "\n"},
		{name: "非法辅助密钥标识", yaml: "Active: k1\nKeys:\n  k1: " + validKey + "\n  'bad key': " + validKey + "\n"},
		{name: "非Base64密钥", yaml: "Active: k1\nKeys:\n  k1: not-base64!!!\n"},
		{name: "过短密钥", yaml: "Active: k1\nKeys:\n  k1: " + shortKey + "\n"},
		{name: "过长密钥", yaml: "Active: k1\nKeys:\n  k1: " + longKey + "\n"},
		{name: "缺少填充的Base64", yaml: "Active: k1\nKeys:\n  k1: " + validKey[:len(validKey)-1] + "\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "keys.yaml")
			require.NoError(t, os.WriteFile(file, []byte(tc.yaml), 0600))
			_, err := LoadKeyring(file)
			require.Error(t, err)
		})
	}
}

// TestNewKeyringInline 验证通过内联配置构造的支付密钥环可正常加解密并在非法输入时拒绝。
func TestNewKeyringInline(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))
	ring, err := NewKeyring("k1", map[string]string{"k1": key})
	require.NoError(t, err)
	row := credentialRecord{TenantID: "000000", MerchantID: 42, Channel: "EPAY", Version: 1}
	require.NoError(t, ring.seal(&row, map[string]string{"merchant_key": "epay-secret"}))
	opened, err := ring.open(row)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"merchant_key": "epay-secret"}, opened)

	_, err = NewKeyring("", nil)
	require.Error(t, err)
	_, err = NewKeyring("k2", map[string]string{"k1": key})
	require.Error(t, err)
}
