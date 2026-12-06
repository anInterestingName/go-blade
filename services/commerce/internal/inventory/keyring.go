// Package inventory 维护持久密钥、租户绑定卡密加密与库存生命周期。
package inventory

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"regexp"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
)

// Keyring 保存独立于JWT和普通字段密钥的持久卡密密钥环。
type Keyring struct {
	active  string
	keys    map[string][]byte
	hashKey []byte
}

// NewKeyring 校验Base64编码32字节密钥，绝不生成缺省密钥。
func NewKeyring(active string, keys map[string]string, hashKey string) (*Keyring, error) {
	k := &Keyring{active: active, keys: map[string][]byte{}}
	valid := regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)
	for version, encoded := range keys {
		b, e := base64.StdEncoding.DecodeString(encoded)
		if e != nil || len(b) != 32 || !valid.MatchString(version) {
			return nil, domain.Fail(xerr.CommerceKeyUnavailable)
		}
		k.keys[version] = b
	}
	b, e := base64.StdEncoding.DecodeString(hashKey)
	if e != nil || len(b) != 32 || len(k.keys[active]) != 32 {
		return nil, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	k.hashKey = b
	for _, key := range k.keys {
		if hmac.Equal(key, b) {
			return nil, domain.Fail(xerr.CommerceKeyUnavailable)
		}
	}
	return k, nil
}

func framed(parts ...string) []byte {
	var b []byte
	for _, p := range parts {
		b = binary.BigEndian.AppendUint32(b, uint32(len(p)))
		b = append(b, p...)
	}
	return b
}

func cardAAD(tenant string, product, sku snowflake.ID) []byte {
	return framed("commerce-card-v1", tenant, product.String(), sku.String())
}

// Hash 计算租户与SKU绑定盲索引；轮换加密密钥不改变去重依据。
func (k *Keyring) Hash(tenant string, sku snowflake.ID, content string) string {
	if k == nil {
		return ""
	}
	m := hmac.New(sha256.New, k.hashKey)
	m.Write(framed("card-index-v1", tenant, sku.String(), content))
	return hex.EncodeToString(m.Sum(nil))
}

// Digest 计算完整规范化预览的不可伪造摘要（默认不跳重、严格校验模式）。
func (k *Keyring) Digest(tenant string, sku snowflake.ID, source string, contents []string) string {
	return k.DigestWithOptions(tenant, sku, source, false, true, contents)
}

// DigestWithOptions 计算绑定跳重开关、严格校验开关与最终入库行序列的不可伪造预览摘要。
func (k *Keyring) DigestWithOptions(tenant string, sku snowflake.ID, source string, skipDuplicates, strictFormat bool, contents []string) string {
	if k == nil {
		return ""
	}
	skipFlag, strictFlag := "0", "0"
	if skipDuplicates {
		skipFlag = "1"
	}
	if strictFormat {
		strictFlag = "1"
	}
	m := hmac.New(sha256.New, k.hashKey)
	m.Write(framed("card-batch-v2", tenant, sku.String(), source, skipFlag, strictFlag))
	for _, c := range contents {
		m.Write(framed(c))
	}
	return hex.EncodeToString(m.Sum(nil))
}

// RequestDigest 计算导入请求的不可伪造幂等参数摘要（与数据库实时状态解耦以支持安全重放）。
func (k *Keyring) RequestDigest(tenant string, sku snowflake.ID, source, previewDigest string, skipDuplicates, strictFormat bool, contents []string) string {
	if k == nil {
		return ""
	}
	skipFlag, strictFlag := "0", "0"
	if skipDuplicates {
		skipFlag = "1"
	}
	if strictFormat {
		strictFlag = "1"
	}
	m := hmac.New(sha256.New, k.hashKey)
	m.Write(framed("card-import-req-v2", tenant, sku.String(), source, previewDigest, skipFlag, strictFlag))
	for _, c := range contents {
		m.Write(framed(c))
	}
	return hex.EncodeToString(m.Sum(nil))
}

// Encrypt 生成持久版本密文并绑定不可变商品、SKU和租户。
func (k *Keyring) Encrypt(tenant string, product, sku snowflake.ID, content string) (model.Card, error) {
	if k == nil {
		return model.Card{}, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	c, e := crypto.EncryptAAD(k.keys[k.active], []byte(content), cardAAD(tenant, product, sku))
	if e != nil {
		return model.Card{}, domain.Fail(xerr.CommerceKeyUnavailable)
	}
	return model.Card{SKUID: sku, Ciphertext: c, KeyVersion: k.active, ContentHash: k.Hash(tenant, sku, content)}, nil
}

// Decrypt 认证原归属与密钥版本，失败只返回安全业务错误。
func (k *Keyring) Decrypt(tenant string, product snowflake.ID, c model.Card) (string, error) {
	if k == nil || c.TenantID != tenant {
		return "", domain.Fail(xerr.CommerceKeyUnavailable)
	}
	p, e := crypto.DecryptAAD(k.keys[c.KeyVersion], c.Ciphertext, cardAAD(tenant, product, c.SKUID))
	if e != nil {
		return "", domain.Fail(xerr.CommerceKeyUnavailable)
	}
	if !hmac.Equal([]byte(c.ContentHash), []byte(k.Hash(tenant, c.SKUID, string(p)))) {
		return "", domain.Fail(xerr.CommerceKeyUnavailable)
	}
	return string(p), nil
}
