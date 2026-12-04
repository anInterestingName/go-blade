// Package jwt 验证单次浏览器签发不影响共享双令牌策略。
package jwt

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestSessionAccessPolicyIsolation 验证绝对期限截断、类型隔离与处理器并发配置保持不变。
func TestSessionAccessPolicyIsolation(t *testing.T) {
	h, err := NewJWTHandler(strings.Repeat("s", 32), time.Hour, 24*time.Hour, "blade")
	require.NoError(t, err)
	now := time.Now().Truncate(time.Second)
	out, err := h.GenerateSessionAccessCtx(context.Background(), TokenPayload{TenantID: "000000", UserID: 1}, SessionAccessOptions{SessionID: "session", Now: now, AbsoluteExpiresAt: now.Add(time.Second)})
	require.NoError(t, err)
	require.Empty(t, out.RefreshToken)
	require.EqualValues(t, 1, out.ExpiresIn)
	claims, err := h.ParseToken(out.AccessToken)
	require.NoError(t, err)
	require.Equal(t, "session", claims.SessionID)
	require.Equal(t, now.Add(time.Second).Unix(), claims.ExpiresAt.Unix())
	_, err = h.ParseRefreshToken(out.AccessToken)
	require.ErrorIs(t, err, ErrTokenTypeMismatch)
	_, err = h.GenerateSessionAccessCtx(context.Background(), TokenPayload{}, SessionAccessOptions{SessionID: "session", Now: now, AbsoluteExpiresAt: now})
	require.ErrorIs(t, err, ErrTokenExpired)
	legacy, err := h.GenerateToken(TokenPayload{UserID: 1})
	require.NoError(t, err)
	require.EqualValues(t, 3600, legacy.ExpiresIn)
	require.NotEmpty(t, legacy.RefreshToken)
	require.Equal(t, time.Hour, h.AccessExpire)
	require.Equal(t, 24*time.Hour, h.RefreshExpire)
}
