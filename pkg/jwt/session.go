// Package jwt 提供与 SpringBlade / Saber 兼容的令牌签发与校验。
package jwt

import (
	"context"
	"time"

	jwtlib "github.com/golang-jwt/jwt/v5"
)

// SessionAccessOptions 为单次签发提供会话身份和时钟，不修改共享处理器配置。
type SessionAccessOptions struct {
	// SessionID 是服务端建立的随机会话标识。
	SessionID string
	// Now 是本次签发的权威时钟。
	Now time.Time
	// AbsoluteExpiresAt 是不能顺延的会话绝对期限。
	AbsoluteExpiresAt time.Time
}

// GenerateSessionAccessCtx 只签发最长十五分钟且不越过会话期限的访问令牌。
func (h *JWTHandler) GenerateSessionAccessCtx(ctx context.Context, payload TokenPayload, opts SessionAccessOptions) (*TokenResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := opts.Now.Truncate(time.Second)
	expires := now.Add(15 * time.Minute)
	if opts.AbsoluteExpiresAt.Before(expires) {
		expires = opts.AbsoluteExpiresAt.Truncate(time.Second)
	}
	if opts.SessionID == "" || now.IsZero() || !expires.After(now) {
		return nil, ErrTokenExpired
	}
	jti, err := generateJTI()
	if err != nil {
		return nil, err
	}
	claims := BladeClaims{
		TenantID: payload.TenantID, UserID: payload.UserID, DeptID: payload.DeptID,
		RoleID: payload.RoleID, RoleName: payload.RoleName, Account: payload.Account,
		UserName: payload.UserName, NickName: payload.NickName, Category: TokenTypeAccess,
		SessionID: opts.SessionID, SessionExpiresAt: opts.AbsoluteExpiresAt.Unix(),
		RegisteredClaims: jwtlib.RegisteredClaims{
			ID: jti, Issuer: h.Issuer, IssuedAt: jwtlib.NewNumericDate(now),
			NotBefore: jwtlib.NewNumericDate(now), ExpiresAt: jwtlib.NewNumericDate(expires),
		},
	}
	raw, err := jwtlib.NewWithClaims(jwtlib.SigningMethodHS256, claims).SignedString(h.SecretKey)
	if err != nil {
		return nil, err
	}
	return &TokenResult{AccessToken: raw, TokenType: "bearer", ExpiresIn: expires.Unix() - now.Unix()}, nil
}
