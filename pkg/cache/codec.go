// Package cache 提供可插拔缓存编解码器及基于 AES-256-GCM + AAD 的多密钥加密编解码器实现。
package cache

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
)

const encryptedValuePrefix = "enc:v1:"

var (
	// ErrDecryptFailed 表示加密缓存读取时发生解密失败、密文被篡改、AAD 不匹配或密钥版本缺失。
	ErrDecryptFailed = errors.New("cache: decrypt failed")
	// ErrValueTooLarge 表示序列化或加密后的缓存值超过 MaxValueBytes 字节上限。
	ErrValueTooLarge = errors.New("cache: value exceeds max size")
)

// Codec 定义与键无关的泛型缓存编解码接口。
type Codec[T any] interface {
	Encode(val T) ([]byte, error)
	Decode(data []byte) (T, error)
}

// KeyedCodec 定义可绑定完整缓存键上下文（例如加密 AAD）的泛型缓存编解码接口。
type KeyedCodec[T any] interface {
	EncodeKey(key string, val T) ([]byte, error)
	DecodeKey(key string, data []byte) (T, error)
}

type encryptedCodecMarker interface {
	isEncryptedCodec() bool
}

// JSONCodec 使用标准库 encoding/json 实现默认泛型缓存编解码器。
type JSONCodec[T any] struct{}

// Encode 将泛型值序列化为 JSON 字节切片。
func (JSONCodec[T]) Encode(val T) ([]byte, error) {
	return json.Marshal(val)
}

// Decode 将 JSON 字节切片反序列化为泛型值。
func (JSONCodec[T]) Decode(data []byte) (T, error) {
	var val T
	err := json.Unmarshal(data, &val)
	return val, err
}

// EncryptedCodecOptions 定义支持多密钥轮转与全键 AAD 绑定的加密编解码器构造参数。
type EncryptedCodecOptions[T any] struct {
	// ActiveKeyID 当前用于写入加密的激活密钥标识（必须存在于 Keys 中，且不能包含 ':' 或空白字符）。
	ActiveKeyID string
	// Keys 密钥环映射（keyID -> 32 字节 AES-256 密钥），构造时执行长度校验与深拷贝隔离。
	Keys map[string][]byte
	// Inner 底层明文序列化编解码器；nil 时默认使用 JSONCodec[T]。
	Inner Codec[T]
	// BindKeyAAD 是否将完整缓存键绑定至 AEAD 附加认证数据（nil 时默认 true）。
	BindKeyAAD *bool
}

// EncryptedCodec 封装基于 AES-256-GCM + AAD 的多密钥轮转加密编解码器，构造期预创建 cipher.AEAD 实例以消除热路径重复分配。
// 密文格式为 "enc:v1:<kid>:<base64.RawStdEncoding>"；配置该编解码器时将强制关闭 L1 本地缓存。
type EncryptedCodec[T any] struct {
	activeKeyID string
	aeads       map[string]cipher.AEAD
	inner       Codec[T]
	bindKeyAAD  bool
}

// NewEncryptedCodec 校验密钥环、预创建并发安全的 cipher.AEAD 实例并构造多密钥轮转加密缓存编解码器。
func NewEncryptedCodec[T any](opts EncryptedCodecOptions[T]) (*EncryptedCodec[T], error) {
	active := strings.TrimSpace(opts.ActiveKeyID)
	if err := validateKeyID(active); err != nil {
		return nil, err
	}
	if len(opts.Keys) == 0 {
		return nil, errors.New("cache: encrypted codec keys cannot be empty")
	}

	aeads := make(map[string]cipher.AEAD, len(opts.Keys))
	for kid, rawKey := range opts.Keys {
		if err := validateKeyID(kid); err != nil {
			return nil, fmt.Errorf("cache: invalid key id %q: %w", kid, err)
		}
		if len(rawKey) != 32 {
			return nil, fmt.Errorf("cache: encryption key %q must be 32 bytes", kid)
		}
		clone := make([]byte, 32)
		copy(clone, rawKey)
		block, err := aes.NewCipher(clone)
		if err != nil {
			return nil, fmt.Errorf("cache: init aes cipher %q: %w", kid, err)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("cache: init gcm %q: %w", kid, err)
		}
		aeads[kid] = aead
	}
	if _, exists := aeads[active]; !exists {
		return nil, fmt.Errorf("cache: active key id %q not found in keyring", active)
	}

	inner := opts.Inner
	if inner == nil {
		inner = JSONCodec[T]{}
	}
	bindKeyAAD := true
	if opts.BindKeyAAD != nil {
		bindKeyAAD = *opts.BindKeyAAD
	}

	return &EncryptedCodec[T]{
		activeKeyID: active,
		aeads:       aeads,
		inner:       inner,
		bindKeyAAD:  bindKeyAAD,
	}, nil
}

func validateKeyID(kid string) error {
	if kid == "" {
		return errors.New("cache: encryption key id cannot be empty")
	}
	for _, r := range kid {
		if r == ':' || unicode.IsSpace(r) {
			return errors.New("cache: encryption key id cannot contain ':' or whitespace")
		}
	}
	return nil
}

func (e *EncryptedCodec[T]) isEncryptedCodec() bool {
	return true
}

func (e *EncryptedCodec[T]) buildAAD(kid, key string) []byte {
	if e.bindKeyAAD {
		return []byte(encryptedValuePrefix + kid + ":" + key)
	}
	return []byte(encryptedValuePrefix + kid)
}

// EncodeKey 使用当前激活密钥与缓存全键 AAD 加密并输出 "enc:v1:<kid>:<base64>" 密文。
func (e *EncryptedCodec[T]) EncodeKey(key string, val T) ([]byte, error) {
	if e == nil {
		return nil, errors.New("cache: encrypted codec is nil")
	}
	aead, ok := e.aeads[e.activeKeyID]
	if !ok {
		return nil, fmt.Errorf("%w: active key unavailable", ErrDecryptFailed)
	}
	plain, err := e.inner.Encode(val)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, errors.New("nonce generation failed")
	}
	cipherBytes := aead.Seal(nonce, nonce, plain, e.buildAAD(e.activeKeyID, key))
	encoded := encryptedValuePrefix + e.activeKeyID + ":" + base64.RawStdEncoding.EncodeToString(cipherBytes)
	return []byte(encoded), nil
}

// DecodeKey 解析密文信封、按 kid 查找对应密钥校验 AAD 并解密反序列化。
func (e *EncryptedCodec[T]) DecodeKey(key string, data []byte) (T, error) {
	var zero T
	if e == nil {
		return zero, fmt.Errorf("%w: encrypted codec is nil", ErrDecryptFailed)
	}
	raw := string(data)
	if !strings.HasPrefix(raw, encryptedValuePrefix) {
		return zero, fmt.Errorf("%w: invalid ciphertext prefix", ErrDecryptFailed)
	}
	rest := strings.TrimPrefix(raw, encryptedValuePrefix)
	kid, b64Payload, ok := strings.Cut(rest, ":")
	if !ok || kid == "" || b64Payload == "" {
		return zero, fmt.Errorf("%w: malformed ciphertext envelope", ErrDecryptFailed)
	}
	aead, exists := e.aeads[kid]
	if !exists {
		return zero, fmt.Errorf("%w: unknown key id %q", ErrDecryptFailed, kid)
	}
	cipherBytes, err := base64.RawStdEncoding.DecodeString(b64Payload)
	if err != nil {
		return zero, fmt.Errorf("%w: invalid base64 payload", ErrDecryptFailed)
	}
	if len(cipherBytes) < aead.NonceSize()+aead.Overhead() {
		return zero, fmt.Errorf("%w: invalid authenticated ciphertext", ErrDecryptFailed)
	}
	nonceSize := aead.NonceSize()
	plain, err := aead.Open(nil, cipherBytes[:nonceSize], cipherBytes[nonceSize:], e.buildAAD(kid, key))
	if err != nil {
		return zero, fmt.Errorf("%w: cipher authentication failed", ErrDecryptFailed)
	}
	val, err := e.inner.Decode(plain)
	if err != nil {
		return zero, err
	}
	return val, nil
}

// Encode 实现无键上下文 Codec[T] 接口（委托至 EncodeKey("", val)）。
func (e *EncryptedCodec[T]) Encode(val T) ([]byte, error) {
	return e.EncodeKey("", val)
}

// Decode 实现无键上下文 Codec[T] 接口（委托至 DecodeKey("", data)）。
func (e *EncryptedCodec[T]) Decode(data []byte) (T, error) {
	return e.DecodeKey("", data)
}
