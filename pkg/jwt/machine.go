// Package jwt 校验 Hydra 签发的机器访问令牌。
package jwt

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"time"

	gojwt "github.com/golang-jwt/jwt/v5"
)

var machineClientID = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,100}$`)

const defaultMachineClockSkewLeeway = 5 * time.Second

var (
	// ErrMachineJWKSUnavailable 表示未能取得机器 JWT 对应的验签公钥。
	ErrMachineJWKSUnavailable = errors.New("机器令牌验签公钥不可用")
	// ErrMachineTokenNotActive 表示机器 JWT 的签发时间或生效时间晚于当前时间。
	ErrMachineTokenNotActive = errors.New("机器令牌尚未生效")
)

// MachineClaims 保存已签名的机器身份、目标受众和协议 scope。
type MachineClaims struct {
	gojwt.RegisteredClaims
	// ClientID 是签发方绑定的不可变客户端 ID。
	ClientID string `json:"client_id"`
	// Scopes 包含授予的动作和租户。
	Scopes []string `json:"scp"`
}

// MachineValidator 复用 JWKS 密钥缓存并校验机器访问令牌声明。
type MachineValidator struct {
	keys   *JWKSValidator
	issuer string
	now    func() time.Time
	leeway time.Duration
}

// NewMachineValidator 创建面向机器令牌的严格验签入口。
func NewMachineValidator(jwksURL, issuer string, client *http.Client) *MachineValidator {
	keys := NewJWKSAccessValidator(jwksURL, issuer, "", 5*time.Minute)
	if client != nil {
		keys.httpClient = client
	}
	return &MachineValidator{
		keys:   keys,
		issuer: issuer,
		now:    time.Now,
		leeway: defaultMachineClockSkewLeeway,
	}
}

// SetRefreshCooldown 调整底层 JWKSValidator 对未知 kid 触发远程刷新的冷却间隔（<=0 表示关闭冷却）。
func (v *MachineValidator) SetRefreshCooldown(cooldown time.Duration) {
	if v == nil || v.keys == nil {
		return
	}
	v.keys.SetRefreshCooldown(cooldown)
}

// Validate 验证 Hydra 机器 JWT 的签名、签发方、受众、限时及不可变客户端身份。
func (v *MachineValidator) Validate(ctx context.Context, raw, audience string) (*MachineClaims, error) {
	if v.issuer == "" || audience == "" || raw == "" || len(raw) > 16384 {
		return nil, ErrTokenInvalid
	}
	nowFn := v.now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn()
	leeway := v.leeway
	if leeway < 0 {
		leeway = 0
	}
	claims := &MachineClaims{}
	var keyErr error
	token, err := gojwt.ParseWithClaims(raw, claims, func(t *gojwt.Token) (any, error) {
		key, err := v.keys.strictKey(ctx, t)
		keyErr = err
		return key, err
	}, gojwt.WithValidMethods([]string{"RS256"}), gojwt.WithIssuer(v.issuer), gojwt.WithAudience(audience),
		gojwt.WithExpirationRequired(), gojwt.WithIssuedAt(),
		gojwt.WithTimeFunc(func() time.Time { return now }), gojwt.WithLeeway(leeway))
	if keyErr != nil {
		return nil, errors.Join(ErrTokenInvalid, ErrMachineJWKSUnavailable)
	}
	if errors.Is(err, gojwt.ErrTokenExpired) {
		return nil, ErrTokenExpired
	}
	if errors.Is(err, gojwt.ErrTokenUsedBeforeIssued) || errors.Is(err, gojwt.ErrTokenNotValidYet) {
		return nil, errors.Join(ErrTokenInvalid, ErrMachineTokenNotActive)
	}
	if err != nil || !token.Valid || claims.IssuedAt == nil || claims.ExpiresAt == nil {
		return nil, ErrTokenInvalid
	}
	// 仅对 iat/nbf 容忍跨机轻微时钟超前，exp 仍严格按当前时间判定已过期。
	if !claims.ExpiresAt.Time.After(now) {
		return nil, ErrTokenExpired
	}
	if !claims.ExpiresAt.After(claims.IssuedAt.Time) ||
		!machineClientID.MatchString(claims.ClientID) || claims.Subject != claims.ClientID ||
		!slices.Contains(claims.Scopes, RPCMachineScope) {
		return nil, ErrTokenInvalid
	}
	return claims, nil
}
