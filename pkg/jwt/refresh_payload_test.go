// Package jwt 验证刷新令牌的身份重载与单次消费约束。
package jwt

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestRefreshTokenWithPayload_SubjectCannotChange 验证重载身份不能切换用户或租户，失败后旧令牌仍已消费。
func TestRefreshTokenWithPayload_SubjectCannotChange(t *testing.T) {
	handler, err := NewJWTHandler("refresh-payload-security-test-secret", time.Hour, 2*time.Hour, "blade")
	require.NoError(t, err)
	tokens, err := handler.GenerateTokenCtx(t.Context(), TokenPayload{TenantID: "100001", UserID: 5})
	require.NoError(t, err)
	_, err = handler.RefreshTokenWithPayloadCtx(t.Context(), tokens.RefreshToken, func(context.Context, *BladeClaims) (TokenPayload, error) {
		return TokenPayload{TenantID: "100002", UserID: 5}, nil
	})
	require.ErrorIs(t, err, ErrTokenInvalid)
	_, err = handler.RefreshTokenCtx(t.Context(), tokens.RefreshToken)
	require.ErrorIs(t, err, ErrRefreshTokenRevoked)
}
