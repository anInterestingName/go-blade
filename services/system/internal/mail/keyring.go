package mail

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	"github.com/go-blade/pkg/crypto"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	"github.com/zeromicro/go-zero/core/conf"
)

const (
	// CredentialAADNamespace 绑定邮件通道凭据版本化 AAD 域分隔符，防止跨子系统或跨表密文重放。
	CredentialAADNamespace = "system-mail-credential/v1"
)

var keyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Keyring 是启动时确定且运行期只读的邮件凭据专用 AES-256-GCM 密钥环。
type Keyring struct {
	active string
	keys   map[string][]byte
}

// NewKeyring 校验并构造内联提供的邮件凭据密钥环（要求每个 key 均为标准 Base64 编码的 32 字节密钥）。
func NewKeyring(active string, source map[string]string) (*Keyring, error) {
	return newKeyring(active, source)
}

// LoadKeyring 从受保护的部署 YAML/JSON 文件加载邮件凭据密钥环，错误消息不回显任何文件内容。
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
		return nil, errors.New("system mail keyring unavailable")
	}
	return newKeyring(cfg.Active, cfg.Keys)
}

// LoadKeyringFromConfig 按系统服务 MailConfig 装配密钥环；当文件与内联均未配置时返回 (nil, nil) 允许服务以降级/兜底模式启动。
func LoadKeyringFromConfig(cfg config.MailConfig) (*Keyring, error) {
	if strings.TrimSpace(cfg.KeyringFile) != "" && cfg.Keyring != nil {
		return nil, errors.New("system mail keyringFile cannot be combined with inline mail keyring")
	}
	if cfg.Keyring != nil {
		return NewKeyring(cfg.Keyring.Active, cfg.Keyring.Keys)
	}
	if file := cfg.EffectiveKeyringFile(); file != "" {
		return LoadKeyring(file)
	}
	return nil, nil
}

func newKeyring(active string, source map[string]string) (*Keyring, error) {
	trimmedActive := strings.TrimSpace(active)
	if !keyIDPattern.MatchString(trimmedActive) || source[trimmedActive] == "" {
		return nil, errors.New("system mail keyring is invalid")
	}
	keys := make(map[string][]byte, len(source))
	for id, encoded := range source {
		if !keyIDPattern.MatchString(id) {
			return nil, errors.New("system mail keyring is invalid")
		}
		raw, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if err != nil || len(raw) != 32 {
			return nil, errors.New("system mail keyring is invalid")
		}
		keys[id] = raw
	}
	return &Keyring{
		active: trimmedActive,
		keys:   keys,
	}, nil
}

// Ready 报告密钥环是否已加载且主加密密钥可用。
func (k *Keyring) Ready() bool {
	return k != nil && k.active != "" && len(k.keys[k.active]) == 32
}

// ActiveKeyID 返回当前用于加密新凭据的主密钥标识。
func (k *Keyring) ActiveKeyID() string {
	if k == nil {
		return ""
	}
	return k.active
}

// CredentialAAD 生成版本化认证附加数据：["system-mail-credential/v1", tenant_id, channel_id, provider, version, key_id]。
func CredentialAAD(tenantID string, channelID snowflake.ID, provider string, version int64, keyID string) []byte {
	b, _ := json.Marshal([]any{
		CredentialAADNamespace,
		tenantID,
		channelID.String(),
		provider,
		version,
		keyID,
	})
	return b
}

// Seal 使用当前主密钥和严格绑定的版本化 AAD 加密通道明文凭据，并在退出前擦除明文字节切片。
func (k *Keyring) Seal(tenantID string, channelID snowflake.ID, provider string, version int64, secret string) (keyID string, ciphertext []byte, err error) {
	if !k.Ready() {
		return "", nil, xerr.NewCode(xerr.MailKeyringUnavailable)
	}
	if strings.TrimSpace(secret) == "" {
		return "", nil, xerr.NewCode(xerr.MailCredentialRequired)
	}
	plain := []byte(secret)
	defer pkgmail.ClearBytes(plain)

	keyID = k.active
	aad := CredentialAAD(tenantID, channelID, provider, version, keyID)
	ciphertext, err = crypto.EncryptAAD(k.keys[keyID], plain, aad)
	if err != nil {
		return "", nil, xerr.NewCode(xerr.MailKeyringUnavailable)
	}
	return keyID, ciphertext, nil
}

// Open 按凭据记录对应的 key_id 与严格绑定的版本化 AAD 解密密文，调用方必须负责 defer pkgmail.ClearBytes(secret)。
func (k *Keyring) Open(row CredentialModel) ([]byte, error) {
	if k == nil {
		return nil, xerr.NewCode(xerr.MailKeyringUnavailable)
	}
	key, ok := k.keys[row.KeyID]
	if !ok || len(key) != 32 {
		return nil, xerr.NewCode(xerr.MailKeyringUnavailable)
	}
	aad := CredentialAAD(row.TenantID, row.ChannelID, row.Provider, row.Version, row.KeyID)
	plain, err := crypto.DecryptAAD(key, row.Ciphertext, aad)
	if err != nil {
		return nil, xerr.NewCodeError(xerr.MailKeyringUnavailable, "邮件通道凭据解密失败，请核对密钥环配置或重新保存凭据")
	}
	return plain, nil
}
