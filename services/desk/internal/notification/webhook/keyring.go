// Package webhook 提供租户级 Webhook / IM 机器人凭据加密密钥环、防 SSRF 拨号与四类驱动签名适配。
package webhook

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/zeromicro/go-zero/core/conf"
)

const (
	// AADNamespace 绑定通知 Webhook 凭据版本化 AAD 域分隔符，防止跨子系统或跨字段密文重放。
	AADNamespace = "desk-notif-webhook/v1"
)

var keyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// ClearBytes 显式擦除内存中的敏感明文字节切片。
func ClearBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}

// Keyring 是通知 Webhook 凭据专用的 AES-256-GCM 密钥环（启动后只读）。
type Keyring struct {
	active string
	keys   map[string][]byte
}

// NewKeyring 校验并构造内联密钥环（每个密钥必须是 Base64 编码的 32 字节）。
func NewKeyring(active string, source map[string]string) (*Keyring, error) {
	trimmedActive := strings.TrimSpace(active)
	if !keyIDPattern.MatchString(trimmedActive) || source[trimmedActive] == "" {
		return nil, errors.New("notif webhook keyring is invalid")
	}
	keys := make(map[string][]byte, len(source))
	for id, encoded := range source {
		if !keyIDPattern.MatchString(id) {
			return nil, errors.New("notif webhook keyring is invalid")
		}
		raw, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if err != nil || len(raw) != 32 {
			return nil, errors.New("notif webhook keyring is invalid")
		}
		keys[id] = raw
	}
	return &Keyring{active: trimmedActive, keys: keys}, nil
}

// LoadKeyring 从受保护的 YAML/JSON 文件加载密钥环。
func LoadKeyring(file string) (*Keyring, error) {
	trimmed := strings.TrimSpace(file)
	if trimmed == "" {
		return nil, nil
	}
	var cfg struct {
		Active string            `json:"active"`
		Keys   map[string]string `json:"keys"`
	}
	if err := conf.Load(trimmed, &cfg); err != nil {
		return nil, errors.New("notif webhook keyring unavailable")
	}
	return NewKeyring(cfg.Active, cfg.Keys)
}

// LoadKeyringFromConfig 按 Desk WebhookKeyringConfig 装配密钥环；未配置时返回 (nil, nil)。
func LoadKeyringFromConfig(cfg config.WebhookKeyringConfig) (*Keyring, error) {
	if strings.TrimSpace(cfg.KeyringFile) != "" && cfg.Active != "" {
		return nil, errors.New("notif webhook keyringFile cannot be combined with inline keys")
	}
	if cfg.Active != "" || len(cfg.Keys) > 0 {
		return NewKeyring(cfg.Active, cfg.Keys)
	}
	if file := cfg.EffectiveKeyringFile(); file != "" {
		return LoadKeyring(file)
	}
	return nil, nil
}

// Ready 报告密钥环是否可用。
func (k *Keyring) Ready() bool {
	return k != nil && k.active != "" && len(k.keys[k.active]) == 32
}

// ActiveKeyID 返回当前主加密密钥标识。
func (k *Keyring) ActiveKeyID() string {
	if k == nil {
		return ""
	}
	return k.active
}

func buildAAD(tenantID string, channelID snowflake.ID, fieldName, keyID string) []byte {
	b, _ := json.Marshal([]any{AADNamespace, tenantID, channelID.String(), fieldName, keyID})
	return b
}

// Seal 使用当前主密钥和严格绑定的 AAD 加密明文字符串，并在返回前擦除明文字节。
func (k *Keyring) Seal(tenantID string, channelID snowflake.ID, fieldName, plaintext string) (keyID string, ciphertext []byte, err error) {
	if !k.Ready() {
		return "", nil, xerr.NewCode(xerr.NotifWebhookKeyringUnavailable)
	}
	plain := []byte(plaintext)
	defer ClearBytes(plain)

	keyID = k.active
	aad := buildAAD(tenantID, channelID, fieldName, keyID)
	ciphertext, err = crypto.EncryptAAD(k.keys[keyID], plain, aad)
	if err != nil {
		return "", nil, xerr.NewCode(xerr.NotifWebhookKeyringUnavailable)
	}
	return keyID, ciphertext, nil
}

// Open 按 keyID 与严格绑定的 AAD 解密密文，调用方必须负责 defer ClearBytes(plain)。
func (k *Keyring) Open(tenantID string, channelID snowflake.ID, fieldName, keyID string, ciphertext []byte) ([]byte, error) {
	if len(ciphertext) == 0 {
		return nil, nil
	}
	if k == nil {
		return nil, xerr.NewCode(xerr.NotifWebhookKeyringUnavailable)
	}
	key, ok := k.keys[keyID]
	if !ok || len(key) != 32 {
		return nil, xerr.NewCode(xerr.NotifWebhookKeyringUnavailable)
	}
	aad := buildAAD(tenantID, channelID, fieldName, keyID)
	plain, err := crypto.DecryptAAD(key, ciphertext, aad)
	if err != nil {
		return nil, xerr.NewCode(xerr.NotifWebhookKeyringUnavailable)
	}
	return plain, nil
}
