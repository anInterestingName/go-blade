package mail

import (
	"bytes"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"testing"

	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	"github.com/stretchr/testify/require"
)

func testKeyBase64(seed byte) string {
	raw := bytes.Repeat([]byte{seed}, 32)
	return base64.StdEncoding.EncodeToString(raw)
}

func TestKeyring_SealOpenAndAADTamperDetection(t *testing.T) {
	kr, err := NewKeyring("v1", map[string]string{
		"v1": testKeyBase64(0x11),
		"v2": testKeyBase64(0x22),
	})
	require.NoError(t, err)
	require.True(t, kr.Ready())
	require.Equal(t, "v1", kr.ActiveKeyID())

	channelID := snowflake.ID(1001)
	keyID, ciphertext, err := kr.Seal("000000", channelID, pkgmail.ProviderSMTP, 1, "super-secret-smtp-password")
	require.NoError(t, err)
	require.Equal(t, "v1", keyID)
	require.NotEmpty(t, ciphertext)
	require.NotContains(t, string(ciphertext), "super-secret-smtp-password")

	row := CredentialModel{
		ChannelID:  channelID,
		Provider:   pkgmail.ProviderSMTP,
		Version:    1,
		KeyID:      keyID,
		Ciphertext: ciphertext,
		TenantID:   "000000",
	}

	plain, err := kr.Open(row)
	require.NoError(t, err)
	require.Equal(t, "super-secret-smtp-password", string(plain))
	pkgmail.ClearBytes(plain)
	require.Equal(t, bytes.Repeat([]byte{0}, len(plain)), plain)

	// 密钥轮换后（主密钥切换至 v2，仍保留 v1）应可正常解密旧密文，新加密使用 v2。
	rotated, err := NewKeyring("v2", map[string]string{
		"v1": testKeyBase64(0x11),
		"v2": testKeyBase64(0x22),
	})
	require.NoError(t, err)
	plainOld, err := rotated.Open(row)
	require.NoError(t, err)
	require.Equal(t, "super-secret-smtp-password", string(plainOld))
	pkgmail.ClearBytes(plainOld)

	keyID2, ciphertext2, err := rotated.Seal("000000", channelID, pkgmail.ProviderSMTP, 2, "new-secret")
	require.NoError(t, err)
	require.Equal(t, "v2", keyID2)
	require.NotEqual(t, ciphertext, ciphertext2)

	// 任意 AAD 绑定维度篡改或密文位翻转必须被 AES-GCM 严格拦截并返回 48406。
	tamperCases := []struct {
		name   string
		mutate func(CredentialModel) CredentialModel
	}{
		{
			name: "cross_tenant_swap",
			mutate: func(c CredentialModel) CredentialModel {
				c.TenantID = "100001"
				return c
			},
		},
		{
			name: "cross_channel_swap",
			mutate: func(c CredentialModel) CredentialModel {
				c.ChannelID = snowflake.ID(2002)
				return c
			},
		},
		{
			name: "cross_provider_swap",
			mutate: func(c CredentialModel) CredentialModel {
				c.Provider = pkgmail.ProviderResendAPI
				return c
			},
		},
		{
			name: "cross_version_swap",
			mutate: func(c CredentialModel) CredentialModel {
				c.Version = 2
				return c
			},
		},
		{
			name: "wrong_key_id",
			mutate: func(c CredentialModel) CredentialModel {
				c.KeyID = "v2"
				return c
			},
		},
		{
			name: "unknown_key_id",
			mutate: func(c CredentialModel) CredentialModel {
				c.KeyID = "missing-key"
				return c
			},
		},
		{
			name: "ciphertext_bit_flip",
			mutate: func(c CredentialModel) CredentialModel {
				dup := append([]byte(nil), c.Ciphertext...)
				dup[len(dup)-1] ^= 0xff
				c.Ciphertext = dup
				return c
			},
		},
	}
	for _, tc := range tamperCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := kr.Open(tc.mutate(row))
			require.Error(t, err)
			var ce *xerr.CodeError
			require.True(t, errors.As(err, &ce))
			require.Equal(t, xerr.MailKeyringUnavailable, ce.Code)
		})
	}
}

func TestKeyring_ValidationAndFileLoad(t *testing.T) {
	var nilKR *Keyring
	require.False(t, nilKR.Ready())
	_, _, err := nilKR.Seal("000000", 1, pkgmail.ProviderSMTP, 1, "secret")
	var ce *xerr.CodeError
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailKeyringUnavailable, ce.Code)

	_, err = nilKR.Open(CredentialModel{KeyID: "v1"})
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailKeyringUnavailable, ce.Code)

	// 无效密钥长度、非法 Base64、非法 key_id、缺少 active 均应被拒绝。
	_, err = NewKeyring("v1", map[string]string{"v1": base64.StdEncoding.EncodeToString([]byte("short"))})
	require.Error(t, err)
	_, err = NewKeyring("v1", map[string]string{"v1": "not-base64!!!"})
	require.Error(t, err)
	_, err = NewKeyring("v2", map[string]string{"v1": testKeyBase64(0x33)})
	require.Error(t, err)
	_, err = NewKeyring("bad key!", map[string]string{"bad key!": testKeyBase64(0x33)})
	require.Error(t, err)

	// 支持从 YAML（PascalCase）与 JSON（camelCase）文件加载密钥环。
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "keyring.yaml")
	require.NoError(t, os.WriteFile(yamlPath, []byte("Active: v1\nKeys:\n  v1: "+testKeyBase64(0x44)+"\n"), 0o600))
	krYAML, err := LoadKeyring(yamlPath)
	require.NoError(t, err)
	require.True(t, krYAML.Ready())

	jsonPath := filepath.Join(dir, "keyring.json")
	require.NoError(t, os.WriteFile(jsonPath, []byte(`{"active":"k2","keys":{"k2":"`+testKeyBase64(0x55)+`"}}`), 0o600))
	krJSON, err := LoadKeyring(jsonPath)
	require.NoError(t, err)
	require.Equal(t, "k2", krJSON.ActiveKeyID())

	// 未配置密钥环时返回 (nil, nil)，允许服务以降级/ENV_FALLBACK 模式启动。
	t.Setenv(config.EnvMailKeyringFile, "")
	krEmpty, err := LoadKeyringFromConfig(config.MailConfig{})
	require.NoError(t, err)
	require.Nil(t, krEmpty)

	// 支持通过 BLADE_MAIL_KEYRING_FILE 环境变量加载密钥环文件。
	t.Setenv(config.EnvMailKeyringFile, yamlPath)
	krEnv, err := LoadKeyringFromConfig(config.MailConfig{})
	require.NoError(t, err)
	require.True(t, krEnv.Ready())

	// 文件与内联密钥环互斥。
	_, err = LoadKeyringFromConfig(config.MailConfig{
		KeyringFile: yamlPath,
		Keyring: &config.MailKeyringConfig{
			Active: "v1",
			Keys:   map[string]string{"v1": testKeyBase64(0x44)},
		},
	})
	require.Error(t, err)
}
