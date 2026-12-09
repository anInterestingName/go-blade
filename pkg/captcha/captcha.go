// Package captcha 提供数字图形验证码生成、渲染与防重放校验能力，通过 pkg/redis 获取全局连接并支持显式注入 Redis 客户端。
package captcha

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"

	pkgredis "github.com/go-blade/pkg/redis"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

type localCaptcha struct {
	code      string
	expiresAt time.Time
}

var localCaptchas = struct {
	sync.Mutex
	entries map[string]localCaptcha
}{entries: make(map[string]localCaptcha)}

var (
	// ErrInvalidCaptchaLength 表示请求的验证码长度非法（必须在 4 至 6 位之间）。
	ErrInvalidCaptchaLength = errors.New("captcha length must be between 4 and 6")
)

const (
	// CaptchaKeyPrefix 验证码在 Redis 中存储的统一键前缀。
	CaptchaKeyPrefix = "blade:captcha:"
	// DefaultCaptchaLength 默认验证码长度。
	DefaultCaptchaLength = 4
	// DefaultCaptchaExpire 默认验证码过期时间（5分钟）。
	DefaultCaptchaExpire = 5 * time.Minute
)

// CaptchaResult 验证码生成结果实体。
type CaptchaResult struct {
	// Key 验证码唯一凭证（UUID/HEX字符串），用于回传比对。
	Key string `json:"key"`
	// Code 纯数字验证码字符串。
	Code string `json:"code"`
	// Image 包含真实随机验证码图形的 Base64 编码 PNG 数据 (data:image/png;base64,...)。
	Image string `json:"image"`
	// ExpireIn 凭据有效持续时间。
	ExpireIn time.Duration `json:"expire_in"`
}

// Store 提供支持显式注入 Redis 客户端的验证码生成与防重放校验服务。
// 当未注入 Redis 客户端时，自动从 pkg/redis 获取全局实例，并在 Redis 未初始化时使用本进程有界 TTL 存储。
type Store struct {
	redis *zeroredis.Redis
}

var defaultStore = &Store{}

// NewStore 创建绑定可选 Redis 客户端的验证码服务；client 为 nil 时回退使用 pkg/redis 全局实例或本地有界存储。
func NewStore(client *zeroredis.Redis) *Store {
	return &Store{redis: client}
}

func (s *Store) resolveRedis() (*zeroredis.Redis, bool) {
	if s != nil && s.redis != nil {
		return s.redis, true
	}
	if r, err := pkgredis.GetRedis(); err == nil && r != nil {
		return r, true
	}
	return nil, false
}

// GenerateCaptcha 生成默认 4 位数字验证码与图形，未配置 Redis 时使用本进程有界 TTL 存储。
func GenerateCaptcha(ctx context.Context, expire time.Duration) (*CaptchaResult, error) {
	return defaultStore.GenerateCaptcha(ctx, expire)
}

// GenerateCaptchaWithLength 生成指定长度数字验证码并存储；已配置 Redis 后的写入故障直接返回错误。
func GenerateCaptchaWithLength(ctx context.Context, length int, expire time.Duration) (*CaptchaResult, error) {
	return defaultStore.GenerateCaptchaWithLength(ctx, length, expire)
}

// VerifyCaptcha 校验指定 key 的验证码是否匹配。
// 如果 clear 为 true 且校验成功，通过 Redis Lua 或本地互斥锁原子消费验证码，防止并发重复提交。
// 校验忽略大小写与首尾空格。
func VerifyCaptcha(ctx context.Context, key, code string, clear bool) (bool, error) {
	return defaultStore.VerifyCaptcha(ctx, key, code, clear)
}

// GenerateCaptcha 使用当前 Store 生成默认 4 位数字验证码与图形。
func (s *Store) GenerateCaptcha(ctx context.Context, expire time.Duration) (*CaptchaResult, error) {
	return s.GenerateCaptchaWithLength(ctx, DefaultCaptchaLength, expire)
}

// GenerateCaptchaWithLength 使用当前 Store 生成指定长度数字验证码并存储；已配置 Redis 后的写入故障直接返回错误。
func (s *Store) GenerateCaptchaWithLength(ctx context.Context, length int, expire time.Duration) (*CaptchaResult, error) {
	if length < 4 || length > 6 {
		return nil, ErrInvalidCaptchaLength
	}
	if expire <= 0 {
		expire = DefaultCaptchaExpire
	}

	keyHex, err := generateRandomHex(16)
	if err != nil {
		return nil, fmt.Errorf("failed to generate random captcha key: %w", err)
	}

	code, err := generateNumericCode(length)
	if err != nil {
		return nil, fmt.Errorf("failed to generate numeric code: %w", err)
	}

	imgBase64, err := renderCaptchaPNG(code)
	if err != nil {
		return nil, fmt.Errorf("failed to render captcha image: %w", err)
	}

	redisKey := CaptchaKeyPrefix + keyHex
	expireSeconds := int(expire.Seconds())
	if expireSeconds <= 0 {
		expireSeconds = 1
	}

	if r, ok := s.resolveRedis(); ok {
		if err := r.SetexCtx(ctx, redisKey, code, expireSeconds); err != nil {
			return nil, fmt.Errorf("failed to save captcha to redis: %w", err)
		}
	} else if err := saveLocalCaptcha(redisKey, code, expire); err != nil {
		return nil, err
	}

	return &CaptchaResult{
		Key:      keyHex,
		Code:     code,
		Image:    imgBase64,
		ExpireIn: expire,
	}, nil
}

// verifyCaptchaLuaScript 使用 Lua 脚本保证验证码比对与单次消费 (clear) 的原子性，避免并发击穿防重放。
// 返回值：1 表示匹配成功并已清理，0 表示不匹配或不存在
const verifyCaptchaLuaScript = `
local stored = redis.call('GET', KEYS[1])
if not stored then
    return 0
end
if string.lower(stored) == string.lower(ARGV[1]) then
    if ARGV[2] == '1' then
        redis.call('DEL', KEYS[1])
    end
    return 1
else
    return 0
end
`

var verifyCaptchaScript = zeroredis.NewScript(verifyCaptchaLuaScript)

// VerifyCaptcha 使用当前 Store 校验指定 key 的验证码是否匹配。
func (s *Store) VerifyCaptcha(ctx context.Context, key, code string, clear bool) (bool, error) {
	cleanKey := strings.TrimSpace(key)
	cleanCode := strings.TrimSpace(code)
	if cleanKey == "" || cleanCode == "" {
		return false, nil
	}

	redisKey := CaptchaKeyPrefix + cleanKey
	r, ok := s.resolveRedis()
	if !ok {
		return verifyLocalCaptcha(redisKey, cleanCode, clear), nil
	}
	clearFlag := "0"
	if clear {
		clearFlag = "1"
	}

	res, err := r.ScriptRunCtx(ctx, verifyCaptchaScript, []string{redisKey}, cleanCode, clearFlag)
	if err != nil {
		return false, fmt.Errorf("failed to eval verify captcha script: %w", err)
	}

	// Redis 脚本返回 1 代表匹配成功
	if intVal, ok := res.(int64); ok && intVal == 1 {
		return true, nil
	}

	return false, nil
}

func saveLocalCaptcha(key, code string, ttl time.Duration) error {
	localCaptchas.Lock()
	defer localCaptchas.Unlock()
	now := time.Now()
	for key, entry := range localCaptchas.entries {
		if !now.Before(entry.expiresAt) {
			delete(localCaptchas.entries, key)
		}
	}
	if len(localCaptchas.entries) >= 4096 {
		return errors.New("local captcha capacity exceeded")
	}
	localCaptchas.entries[key] = localCaptcha{code: code, expiresAt: now.Add(ttl)}
	return nil
}

func verifyLocalCaptcha(key, code string, clear bool) bool {
	localCaptchas.Lock()
	defer localCaptchas.Unlock()
	entry, ok := localCaptchas.entries[key]
	if !ok {
		return false
	}
	if !time.Now().Before(entry.expiresAt) {
		delete(localCaptchas.entries, key)
		return false
	}
	if !strings.EqualFold(entry.code, code) {
		return false
	}
	if clear {
		delete(localCaptchas.entries, key)
	}
	return true
}

// generateNumericCode 生成指定位数的纯数字随机验证码字符串。
func generateNumericCode(length int) (string, error) {
	const digits = "0123456789"
	b := make([]byte, length)
	maxVal := big.NewInt(int64(len(digits)))
	for i := 0; i < length; i++ {
		num, err := rand.Int(rand.Reader, maxVal)
		if err != nil {
			return "", err
		}
		b[i] = digits[num.Int64()]
	}
	return string(b), nil
}

// generateRandomHex 生成指定字节数的十六进制随机字符串。
func generateRandomHex(byteCount int) (string, error) {
	b := make([]byte, byteCount)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
