// Package crypto 提供企业级字段级透明对称加解密 (AES-256-GCM)、HMAC-SHA256 密文精确检索盲索引、
// GORM EncryptedString 透明落盘序列化类型，以及基于结构体 Tag (`mask:"phone|email|id_card|bank_card|name|secret"`) 的响应数据脱敏能力。
package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"sync"
)

const (
	// CipherPrefix 标记字符串已经过 AES-256-GCM 加密的标准版本前缀，防止二次重复加密。
	CipherPrefix = "enc:v1:"
	// EnvMasterKey 显式注入全局字段级加解密主密钥的环境变量名称。
	EnvMasterKey = "BLADE_CRYPTO_MASTER_KEY"
	// MaskedPlaceholder 密码、密钥与令牌等高度敏感字段的统一掩码占位符。
	MaskedPlaceholder = "******"
	// defaultMasterSecret 仅用于本地 dev 或未声明 APP_ENV 时的开发/测试兼容兜底密钥。
	defaultMasterSecret = "go-blade-default-aes256-master-key"
)

var (
	// ErrCipherNotInitialized 表示全局字段级加解密或盲索引密钥尚未初始化。
	ErrCipherNotInitialized = errors.New("crypto cipher is not initialized")

	keyMu          sync.RWMutex
	defaultAEAD    cipher.AEAD
	defaultHMACKey []byte
)

func init() {
	initDefaultKey(os.Getenv)
}

func initDefaultKey(getenv func(string) string) {
	resetGlobalKey()
	if envKey := strings.TrimSpace(getenv(EnvMasterKey)); envKey != "" {
		_ = SetGlobalKey(envKey)
		return
	}
	// 仅在显式 APP_ENV=dev 时启用兜底密钥；
	// 未设置 APP_ENV 或处于 prod/test 等受控环境且未配置 BLADE_CRYPTO_MASTER_KEY / 调用 SetGlobalKey 时保持未初始化状态（Fail-Closed）。
	appEnv := strings.ToLower(strings.TrimSpace(getenv("APP_ENV")))
	if appEnv == "dev" {
		_ = SetGlobalKey(defaultMasterSecret)
	}
}

// IsInitialized 报告全局字段级加解密与盲索引主密钥是否已就绪。
func IsInitialized() bool {
	keyMu.RLock()
	ready := defaultAEAD != nil && len(defaultHMACKey) > 0
	keyMu.RUnlock()
	return ready
}

func resetGlobalKey() {
	keyMu.Lock()
	defaultAEAD = nil
	defaultHMACKey = nil
	keyMu.Unlock()
}

// SetGlobalKey 设置全局默认的字段级加解密与盲索引主密钥（通过 SHA-256 派生出标准 32 字节 AES-256 密钥）。
func SetGlobalKey(secret string) error {
	clean := strings.TrimSpace(secret)
	if clean == "" {
		return errors.New("crypto master secret must not be empty")
	}
	derived := sha256.Sum256([]byte(clean))
	block, err := aes.NewCipher(derived[:])
	if err != nil {
		return err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}

	hmacSeed := sha256.Sum256([]byte("hmac-blind-index:" + clean))

	keyMu.Lock()
	defaultAEAD = aead
	defaultHMACKey = append([]byte(nil), hmacSeed[:]...)
	keyMu.Unlock()
	return nil
}

// Encrypt 使用全局 AES-256-GCM 密钥加密明文字符串，输出带 `"enc:v1:"` 前缀的 Base64 密文。
// 若输入为空或已携带 `"enc:v1:"` 前缀，则幂等原样返回。
func Encrypt(plaintext string) (string, error) {
	if plaintext == "" || strings.HasPrefix(plaintext, CipherPrefix) {
		return plaintext, nil
	}
	keyMu.RLock()
	aead := defaultAEAD
	keyMu.RUnlock()
	if aead == nil {
		return "", ErrCipherNotInitialized
	}

	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("generate nonce failed: %w", err)
	}

	sealed := aead.Seal(nonce, nonce, []byte(plaintext), nil)
	return CipherPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

// Decrypt 解密带有 `"enc:v1:"` 前缀的 AES-256-GCM 密文；若输入未携带该前缀，则视为历史明文数据直接返回。
func Decrypt(ciphertext string) (string, error) {
	if ciphertext == "" || !strings.HasPrefix(ciphertext, CipherPrefix) {
		return ciphertext, nil
	}
	rawB64 := strings.TrimPrefix(ciphertext, CipherPrefix)
	data, err := base64.StdEncoding.DecodeString(rawB64)
	if err != nil {
		return "", fmt.Errorf("decode cipher base64 failed: %w", err)
	}

	keyMu.RLock()
	aead := defaultAEAD
	keyMu.RUnlock()
	if aead == nil {
		return "", ErrCipherNotInitialized
	}

	nonceSize := aead.NonceSize()
	if len(data) < nonceSize {
		return "", errors.New("ciphertext too short")
	}

	nonce, encrypted := data[:nonceSize], data[nonceSize:]
	opened, err := aead.Open(nil, nonce, encrypted, nil)
	if err != nil {
		return "", fmt.Errorf("aes-gcm decrypt failed: %w", err)
	}
	return string(opened), nil
}

// BlindIndex 计算敏感明文（如手机号、身份证号）的 HMAC-SHA256 确定性盲索引摘要（64 位十六进制字符串）。
// 用于在数据库中对加密列建立等值查询索引（如 `WHERE phone_index = ?`），避免暴露原始明文。
func BlindIndex(plaintext string) string {
	trimmed := strings.TrimSpace(plaintext)
	if trimmed == "" {
		return ""
	}
	keyMu.RLock()
	hmacKey := defaultHMACKey
	keyMu.RUnlock()
	if len(hmacKey) == 0 {
		panic("crypto hmac key is not initialized")
	}

	mac := hmac.New(sha256.New, hmacKey)
	_, _ = mac.Write([]byte(trimmed))
	return hex.EncodeToString(mac.Sum(nil))
}

// EncryptedString 实现 GORM `driver.Valuer` 与 `sql.Scanner` 接口的透明加密字符串类型。
// 写入数据库时自动执行 AES-256-GCM 加密，从数据库查询读取时自动解密还原为明文。
type EncryptedString string

// Value 实现 driver.Valuer 接口，在写入 SQL 数据库前自动加密。
func (es EncryptedString) Value() (driver.Value, error) {
	if es == "" {
		return "", nil
	}
	return Encrypt(string(es))
}

// Scan 实现 sql.Scanner 接口，在从 SQL 数据库读取后自动解密。
func (es *EncryptedString) Scan(value any) error {
	if value == nil {
		*es = ""
		return nil
	}
	var raw string
	switch v := value.(type) {
	case string:
		raw = v
	case []byte:
		raw = string(v)
	default:
		raw = fmt.Sprintf("%v", v)
	}
	plain, err := Decrypt(raw)
	if err != nil {
		return err
	}
	*es = EncryptedString(plain)
	return nil
}

// String 返回解密后的明文字符串。
func (es EncryptedString) String() string {
	return string(es)
}

// MaskPhone 对手机号码字符串执行掩码脱敏（例如 `"13812345678"` -> `"138****5678"`）。
// 若长度不足以按标准手机号保留前 3 后 4，则按安全降级规则掩码中间字符。
func MaskPhone(phone string) string {
	trimmed := strings.TrimSpace(phone)
	if trimmed == "" {
		return ""
	}
	runes := []rune(trimmed)
	n := len(runes)
	if n >= 7 {
		return string(runes[:3]) + "****" + string(runes[n-4:])
	}
	if n <= 2 {
		return MaskedPlaceholder
	}
	return string(runes[:1]) + "****" + string(runes[n-1:])
}

// MaskIDCard 对身份证号字符串执行掩码脱敏（保留前 6 位与后 4 位，中间替换为 `"********"`）。
func MaskIDCard(idCard string) string {
	trimmed := strings.TrimSpace(idCard)
	if trimmed == "" {
		return ""
	}
	runes := []rune(trimmed)
	n := len(runes)
	if n >= 15 {
		return string(runes[:6]) + "********" + string(runes[n-4:])
	}
	return MaskPhone(trimmed)
}

// MaskEmail 对电子邮箱地址进行掩码脱敏（例如 `"alice@example.com"` -> `"a***e@example.com"`）。
func MaskEmail(email string) string {
	trimmed := strings.TrimSpace(email)
	atIdx := strings.IndexByte(trimmed, '@')
	if atIdx <= 0 {
		return trimmed
	}
	local := []rune(trimmed[:atIdx])
	domain := trimmed[atIdx:]
	if len(local) == 1 {
		return string(local[0]) + "***" + domain
	}
	return string(local[0]) + "***" + string(local[len(local)-1]) + domain
}

// MaskBankCard 对银行卡号进行掩码脱敏（保留前 4 位与后 4 位，中间替换为 `"********"`）。
func MaskBankCard(card string) string {
	trimmed := strings.TrimSpace(card)
	runes := []rune(trimmed)
	if len(runes) > 8 {
		return string(runes[:4]) + "********" + string(runes[len(runes)-4:])
	}
	return MaskPhone(trimmed)
}

// MaskChineseName 对姓名进行掩码脱敏（例如 `"张三"` -> `"张*"`，`"欧阳修"` -> `"欧*修"`）。
func MaskChineseName(name string) string {
	trimmed := strings.TrimSpace(name)
	runes := []rune(trimmed)
	n := len(runes)
	if n <= 1 {
		return trimmed
	}
	if n == 2 {
		return string(runes[0]) + "*"
	}
	return string(runes[0]) + strings.Repeat("*", n-2) + string(runes[n-1])
}

// MaskByRule 根据指定的脱敏规则名称（phone, email, id_card, bank_card, name, secret）对字符串进行脱敏。
func MaskByRule(rule, val string) string {
	if val == "" {
		return ""
	}
	switch strings.ToLower(strings.TrimSpace(rule)) {
	case "phone", "mobile":
		return MaskPhone(val)
	case "id_card", "idcard":
		return MaskIDCard(val)
	case "email":
		return MaskEmail(val)
	case "bank_card", "bankcard":
		return MaskBankCard(val)
	case "name", "real_name":
		return MaskChineseName(val)
	case "secret", "password", "token":
		return MaskedPlaceholder
	default:
		return val
	}
}

type maskFieldStep struct {
	index int
	rule  string
	child *maskTypePlan
}

type maskTypePlan struct {
	kind      reflect.Kind
	needsMask bool
	hasCycle  bool
	elem      *maskTypePlan
	fields    []maskFieldStep
}

type maskVisitKey struct {
	ptr uintptr
	typ reflect.Type
}

var maskPlanCache sync.Map // map[reflect.Type]*maskTypePlan

// TypeNeedsMask 返回指定类型及其可达导出字段是否包含 `mask` 标签或动态接口成员。
func TypeNeedsMask(t reflect.Type) bool {
	if t == nil {
		return false
	}
	plan := getMaskTypePlan(t)
	return plan != nil && plan.needsMask
}

func getMaskTypePlan(t reflect.Type) *maskTypePlan {
	if t == nil {
		return nil
	}
	if cached, ok := maskPlanCache.Load(t); ok {
		return cached.(*maskTypePlan)
	}
	nodes := make(map[reflect.Type]*maskTypePlan)
	visiting := make(map[reflect.Type]bool)
	var build func(cur reflect.Type) *maskTypePlan
	build = func(cur reflect.Type) *maskTypePlan {
		if existing, ok := nodes[cur]; ok {
			if visiting[cur] {
				existing.hasCycle = true
			}
			return existing
		}
		if cached, ok := maskPlanCache.Load(cur); ok {
			return cached.(*maskTypePlan)
		}
		p := &maskTypePlan{kind: cur.Kind()}
		nodes[cur] = p
		visiting[cur] = true
		defer delete(visiting, cur)
		switch cur.Kind() {
		case reflect.Interface:
			p.needsMask = true
			p.hasCycle = true
		case reflect.Pointer, reflect.Slice, reflect.Array:
			p.elem = build(cur.Elem())
		case reflect.Struct:
			n := cur.NumField()
			for i := 0; i < n; i++ {
				ft := cur.Field(i)
				if !ft.IsExported() {
					continue
				}
				tag := strings.TrimSpace(ft.Tag.Get("mask"))
				if tag != "" && ft.Type.Kind() == reflect.String {
					p.needsMask = true
					p.fields = append(p.fields, maskFieldStep{index: i, rule: tag})
					continue
				}
				if child := build(ft.Type); child != nil {
					p.fields = append(p.fields, maskFieldStep{index: i, child: child})
				}
			}
		}
		return p
	}

	_ = build(t)
	// 通过不动点传播确保互递归结构体（如树型/图节点）能准确聚合子树的 needsMask 与 hasCycle 标记。
	changed := true
	for changed {
		changed = false
		for _, p := range nodes {
			if !p.hasCycle {
				if p.elem != nil && p.elem.hasCycle {
					p.hasCycle = true
					changed = true
				} else {
					for _, f := range p.fields {
						if f.child != nil && f.child.hasCycle {
							p.hasCycle = true
							changed = true
							break
						}
					}
				}
			}
			if p.needsMask {
				continue
			}
			if p.elem != nil && p.elem.needsMask {
				p.needsMask = true
				changed = true
				continue
			}
			for _, f := range p.fields {
				if f.rule != "" || (f.child != nil && f.child.needsMask) {
					p.needsMask = true
					changed = true
					break
				}
			}
		}
	}
	for typ, p := range nodes {
		if !p.needsMask {
			p.elem = nil
			p.fields = nil
		} else if len(p.fields) > 0 {
			active := p.fields[:0]
			for _, f := range p.fields {
				if f.rule != "" || (f.child != nil && f.child.needsMask) {
					active = append(active, f)
				}
			}
			p.fields = active
		}
		actual, _ := maskPlanCache.LoadOrStore(typ, p)
		nodes[typ] = actual.(*maskTypePlan)
	}
	return nodes[t]
}

// MaskStruct 递归扫描结构体指针（或结构体切片指针）中含有 `mask:"..."` 标签的字符串字段并原地执行脱敏。
func MaskStruct(target any) {
	if target == nil {
		return
	}
	rv := reflect.ValueOf(target)
	var visited map[maskVisitKey]struct{}
	applyMaskPlan(rv, getMaskTypePlan(rv.Type()), &visited)
}

func applyMaskPlan(v reflect.Value, plan *maskTypePlan, visited *map[maskVisitKey]struct{}) {
	if plan == nil || !plan.needsMask {
		return
	}
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return
		}
		if plan.hasCycle || *visited != nil {
			if *visited == nil {
				*visited = make(map[maskVisitKey]struct{}, 8)
			}
			key := maskVisitKey{ptr: v.Pointer(), typ: v.Type()}
			if _, seen := (*visited)[key]; seen {
				return
			}
			(*visited)[key] = struct{}{}
		}
		v = v.Elem()
		if plan.kind == reflect.Pointer {
			plan = plan.elem
			if plan == nil || !plan.needsMask {
				return
			}
		}
	}
	if v.Kind() == reflect.Interface {
		if v.IsNil() {
			return
		}
		elem := v.Elem()
		applyMaskPlan(elem, getMaskTypePlan(elem.Type()), visited)
		return
	}

	switch plan.kind {
	case reflect.Struct:
		for _, step := range plan.fields {
			fv := v.Field(step.index)
			if !fv.CanSet() {
				continue
			}
			if step.rule != "" {
				fv.SetString(MaskByRule(step.rule, fv.String()))
				continue
			}
			applyMaskPlan(fv, step.child, visited)
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			applyMaskPlan(v.Index(i), plan.elem, visited)
		}
	}
}
