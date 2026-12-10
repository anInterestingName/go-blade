// Package jwt 提供与 SpringBlade / Saber 前端规范兼容的 JWT 解析与签发服务。
// 支持基于 JWKS (JSON Web Key Set) 的公钥验签与 Ory Hydra 令牌解析。
package jwt

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/sync/singleflight"
)

const defaultJWKSRefreshCooldown = 30 * time.Second

var (
	// ErrJWKSKeyNotFound 未能从 JWKS 中找到对应 kid 的公钥
	ErrJWKSKeyNotFound = errors.New("jwks key not found for given kid")
	// ErrJWKSUnsupportedKeyType 不支持的公钥加密类型（当前支持 RSA）
	ErrJWKSUnsupportedKeyType = errors.New("unsupported jwks key type")
)

// JSONWebKey JWK 键描述
type JSONWebKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// JSONWebKeySet JWKS 集合响应
type JSONWebKeySet struct {
	Keys []JSONWebKey `json:"keys"`
}

// JWKSValidator 支持动态拉取或注入 JWKS 公钥并校验 Token 的校验器接口。
type JWKSValidator struct {
	jwksURL         string
	httpClient      *http.Client
	mu              sync.RWMutex
	keys            map[string]*rsa.PublicKey
	updatedAt       time.Time
	lastRefreshAt   time.Time
	cacheTTL        time.Duration
	refreshCooldown time.Duration
	refreshGroup    singleflight.Group
	issuer          string
	audience        string
	strict          bool
}

// NewJWKSAccessValidator 创建严格校验发行者、API 受众和 Blade 访问令牌身份的验签器。
// issuer 或 audience 为空时拒绝所有令牌，避免将 ID Token 当作 API 访问令牌。
func NewJWKSAccessValidator(jwksURL, issuer, audience string, cacheTTL time.Duration) *JWKSValidator {
	v := NewJWKSValidator(jwksURL, cacheTTL)
	v.issuer, v.audience, v.strict = issuer, audience, true
	return v
}

type jwksClaims struct {
	BladeClaims
}

func (c *jwksClaims) UnmarshalJSON(data []byte) error {
	if err := json.Unmarshal(data, &c.BladeClaims); err != nil {
		return err
	}
	var envelope struct {
		Ext json.RawMessage `json:"ext"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return err
	}
	// Hydra 默认将 access_token 自定义声明放在 ext，标准声明仍来自已签名的顶层。
	if len(envelope.Ext) > 0 && string(envelope.Ext) != "null" {
		var identity BladeClaims
		if err := json.Unmarshal(envelope.Ext, &identity); err != nil {
			return err
		}
		identity.RegisteredClaims = c.RegisteredClaims
		c.BladeClaims = identity
	}
	return nil
}

// defaultJWTPooledTransport 克隆标准库默认传输层并提升每主机连接池上限，供 JWKS 与机器令牌客户端共用。
func defaultJWTPooledTransport() *http.Transport {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.MaxIdleConnsPerHost = 64
	if tr.MaxIdleConns < 128 {
		tr.MaxIdleConns = 128
	}
	return tr
}

// NewJWKSValidator 创建并初始化一个 JWKS 公钥验签器。
// jwksURL: Hydra 的公钥端点，例如 "http://localhost:4444/.well-known/jwks.json"。如果为空则需要手动 SetPublicKey 注入。
// cacheTTL: 远程 JWKS 公钥缓存有效期（推荐 1 小时）。
func NewJWKSValidator(jwksURL string, cacheTTL time.Duration) *JWKSValidator {
	if cacheTTL <= 0 {
		cacheTTL = time.Hour
	}
	return &JWKSValidator{
		jwksURL:         jwksURL,
		cacheTTL:        cacheTTL,
		refreshCooldown: defaultJWKSRefreshCooldown,
		httpClient:      &http.Client{Timeout: 10 * time.Second, Transport: defaultJWTPooledTransport()},
		keys:            make(map[string]*rsa.PublicKey),
	}
}

// SetRefreshCooldown 设置未知 kid 触发远程 JWKS 刷新的最小冷却间隔（<=0 表示关闭冷却）。
func (v *JWKSValidator) SetRefreshCooldown(cooldown time.Duration) {
	if cooldown < 0 {
		cooldown = 0
	}
	v.mu.Lock()
	v.refreshCooldown = cooldown
	v.mu.Unlock()
}

// SetRSAPublicKey 手动设置某个 kid 对应的 RSA 公钥（通常用于单元测试或预置静态公钥）。
func (v *JWKSValidator) SetRSAPublicKey(kid string, pubKey *rsa.PublicKey) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.keys[kid] = pubKey
}

// RefreshKeys 强制刷新 JWKS 公钥集合（并发调用通过 singleflight 归并）。
func (v *JWKSValidator) RefreshKeys(ctx context.Context) error {
	if v.jwksURL == "" {
		return errors.New("jwks url is empty")
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	_, err, _ := v.refreshGroup.Do("refresh", func() (any, error) {
		fetchCtx := context.Background()
		if ctx != nil {
			fetchCtx = context.WithoutCancel(ctx)
		}
		fetchCtx, cancel := context.WithTimeout(fetchCtx, 10*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(fetchCtx, http.MethodGet, v.jwksURL, nil)
		if err != nil {
			return nil, err
		}

		resp, err := v.httpClient.Do(req)
		if err != nil {
			v.mu.Lock()
			v.lastRefreshAt = time.Now()
			v.mu.Unlock()
			return nil, fmt.Errorf("failed to fetch jwks: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			v.mu.Lock()
			v.lastRefreshAt = time.Now()
			v.mu.Unlock()
			return nil, fmt.Errorf("fetch jwks returned non-200 code: %d", resp.StatusCode)
		}

		var jwks JSONWebKeySet
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&jwks); err != nil {
			v.mu.Lock()
			v.lastRefreshAt = time.Now()
			v.mu.Unlock()
			return nil, fmt.Errorf("failed to decode jwks json: %w", err)
		}

		newKeys := make(map[string]*rsa.PublicKey)
		for _, k := range jwks.Keys {
			if v.strict && ((k.Use != "" && k.Use != "sig") || (k.Alg != "" && k.Alg != "RS256")) {
				continue
			}
			if k.Kty == "RSA" && k.N != "" && k.E != "" {
				pub, err := parseRSAPublicKey(k.N, k.E)
				if err == nil {
					newKeys[k.Kid] = pub
				}
			}
		}

		now := time.Now()
		v.mu.Lock()
		v.keys = newKeys
		v.updatedAt = now
		v.lastRefreshAt = now
		v.mu.Unlock()

		return nil, nil
	})
	return err
}

func (v *JWKSValidator) strictKey(ctx context.Context, token *jwt.Token) (any, error) {
	kid, ok := token.Header["kid"].(string)
	if !ok || kid == "" || len(kid) > 256 {
		return nil, ErrJWKSKeyNotFound
	}
	return v.GetKey(ctx, kid)
}

// GetKey 根据 kid 获取对应的 RSA 公钥，必要时自动拉取刷新（未知 kid 受冷却期限制）。
func (v *JWKSValidator) GetKey(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	v.mu.RLock()
	key, exists := v.keys[kid]
	expired := time.Since(v.updatedAt) > v.cacheTTL
	inCooldown := v.refreshCooldown > 0 && !v.lastRefreshAt.IsZero() && time.Since(v.lastRefreshAt) < v.refreshCooldown
	v.mu.RUnlock()

	if exists && !expired {
		return key, nil
	}

	if !exists && inCooldown {
		return nil, ErrJWKSKeyNotFound
	}

	// 尝试刷新
	if v.jwksURL != "" {
		if err := v.RefreshKeys(ctx); err != nil && !exists {
			return nil, err
		}
	}

	v.mu.RLock()
	defer v.mu.RUnlock()
	if k, ok := v.keys[kid]; ok {
		return k, nil
	}

	return nil, ErrJWKSKeyNotFound
}

// parseAndValidateSignature 仅基于 JWKS 公钥完成签名与策略校验，不查询吊销黑名单。
func (v *JWKSValidator) parseAndValidateSignature(ctx context.Context, tokenStr string) (*BladeClaims, error) {
	tokenStr = normalizeTokenString(tokenStr)

	if tokenStr == "" {
		return nil, ErrTokenInvalid
	}

	var options []jwt.ParserOption
	if v.strict {
		if v.issuer == "" || v.audience == "" {
			return nil, ErrTokenInvalid
		}
		options = []jwt.ParserOption{jwt.WithIssuer(v.issuer), jwt.WithAudience(v.audience), jwt.WithExpirationRequired(), jwt.WithValidMethods([]string{"RS256"})}
	}
	token, err := jwt.ParseWithClaims(tokenStr, &jwksClaims{}, func(t *jwt.Token) (interface{}, error) {
		if v.strict {
			return v.strictKey(ctx, t)
		}
		if _, ok := t.Method.(*jwt.SigningMethodRSA); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}

		kid, ok := t.Header["kid"].(string)
		if !ok || kid == "" {
			// 如果没有 kid 且只有一个公钥，则尝试使用唯一的公钥
			v.mu.RLock()
			defer v.mu.RUnlock()
			if len(v.keys) == 1 {
				for _, k := range v.keys {
					return k, nil
				}
			}
			return nil, ErrJWKSKeyNotFound
		}

		return v.GetKey(ctx, kid)
	}, options...)

	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return nil, ErrTokenExpired
		}
		return nil, ErrTokenInvalid
	}

	if parsed, ok := token.Claims.(*jwksClaims); ok && token.Valid {
		claims := &parsed.BladeClaims
		if v.strict && (claims.Category != TokenTypeAccess || claims.TenantID == "" || claims.UserID <= 0 || claims.Subject != claims.TenantID+":"+strconv.FormatInt(claims.UserID, 10)) {
			return nil, ErrTokenInvalid
		}
		if claims.Category == TokenTypeRefresh {
			return nil, ErrTokenTypeMismatch
		}
		if claims.Category == "" {
			claims.Category = TokenTypeAccess
		}
		return claims, nil
	}

	return nil, ErrTokenInvalid
}

func (v *JWKSValidator) validateSignature(ctx context.Context, tokenStr string) (*BladeClaims, error) {
	return v.parseAndValidateSignature(ctx, tokenStr)
}

// ParseAndValidate 解析基于 JWKS 签名的 JWT 并校验签名与吊销状态，返回 BladeClaims。
func (v *JWKSValidator) ParseAndValidate(ctx context.Context, tokenStr string) (*BladeClaims, error) {
	claims, err := v.parseAndValidateSignature(ctx, tokenStr)
	if err != nil {
		return nil, err
	}
	if IsTokenRevoked(ctx, tokenStr) {
		return nil, ErrTokenRevoked
	}
	return claims, nil
}

// ParseToken 使用 JWKS 公钥校验并解析客户端传入的访问令牌。
func (v *JWKSValidator) ParseToken(tokenStr string) (*BladeClaims, error) {
	return v.ParseAndValidate(context.Background(), tokenStr)
}

// ParseTokenWithContext 携带上下文使用 JWKS 公钥校验并解析客户端传入的访问令牌。
func (v *JWKSValidator) ParseTokenWithContext(ctx context.Context, tokenStr string) (*BladeClaims, error) {
	return v.ParseAndValidate(ctx, tokenStr)
}

// ValidateToken 实现 TokenValidator 接口，使用 JWKS 公钥校验并解析访问令牌。
func (v *JWKSValidator) ValidateToken(ctx context.Context, tokenStr string) (*BladeClaims, error) {
	return v.ParseAndValidate(ctx, tokenStr)
}

// parseRSAPublicKey 将 JWK 的 N 和 E 模数与指数转换成 rsa.PublicKey
func parseRSAPublicKey(nStr, eStr string) (*rsa.PublicKey, error) {
	nBytes, err := base64.RawURLEncoding.DecodeString(nStr)
	if err != nil {
		return nil, err
	}
	eBytes, err := base64.RawURLEncoding.DecodeString(eStr)
	if err != nil {
		return nil, err
	}

	n := new(big.Int).SetBytes(nBytes)
	var eInt int
	for _, b := range eBytes {
		eInt = (eInt << 8) | int(b)
	}

	return &rsa.PublicKey{
		N: n,
		E: eInt,
	}, nil
}
