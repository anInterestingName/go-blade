// Package configuration 封装支付凭据专用密钥环与版本化 AAD。
package configuration

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"regexp"

	"github.com/go-blade/pkg/crypto"
	"github.com/zeromicro/go-zero/core/conf"
)

var keyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Keyring 是启动时确定且运行期只读的支付专用密钥环。
type Keyring struct {
	active string
	keys   map[string][]byte
}

// NewKeyring 校验并构造内联提供的支付专用密钥环。
func NewKeyring(active string, source map[string]string) (*Keyring, error) {
	return newKeyring(active, source)
}

// LoadKeyring 从受保护的部署文件加载支付专用密钥环。
func LoadKeyring(file string) (*Keyring, error) {
	if file == "" {
		return nil, nil
	}
	var config struct {
		// Active 是用于加密新凭据的密钥标识。
		Active string
		// Keys 为 Base64 编码的 32 字节密钥。
		Keys map[string]string
	}
	if err := conf.Load(file, &config); err != nil {
		return nil, errors.New("commerce payment keyring unavailable")
	}
	return newKeyring(config.Active, config.Keys)
}

func newKeyring(active string, source map[string]string) (*Keyring, error) {
	if !keyIDPattern.MatchString(active) || source[active] == "" {
		return nil, errors.New("commerce payment keyring is invalid")
	}
	keys := make(map[string][]byte, len(source))
	for id, encoded := range source {
		raw, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if !keyIDPattern.MatchString(id) || err != nil || len(raw) != 32 {
			return nil, errors.New("commerce payment keyring is invalid")
		}
		keys[id] = raw
	}
	return &Keyring{active: active, keys: keys}, nil
}

func credentialAAD(row credentialRecord) []byte {
	b, _ := json.Marshal([]any{"commerce-payment-credential/v1", row.TenantID, row.MerchantID.String(), row.Channel, row.Version, row.KeyID})
	return b
}

func (k *Keyring) seal(row *credentialRecord, fields map[string]string) error {
	row.KeyID = k.active
	raw, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	defer clear(raw)
	row.Ciphertext, err = crypto.EncryptAAD(k.keys[row.KeyID], raw, credentialAAD(*row))
	return err
}

func (k *Keyring) open(row credentialRecord) (map[string]string, error) {
	raw, err := crypto.DecryptAAD(k.keys[row.KeyID], row.Ciphertext, credentialAAD(row))
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var fields map[string]string
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, errors.New("commerce payment credential is invalid")
	}
	return fields, nil
}
