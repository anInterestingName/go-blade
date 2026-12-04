// Package oss 验证本地存储签名不会依赖公开的缺省密钥。
package oss

import (
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
)

// TestLocalSignature_BindsKeyAndProvider 验证签名绑定对象、租户、过期时间与独立实例密钥。
func TestLocalSignature_BindsKeyAndProvider(t *testing.T) {
	a, err := NewLocalProvider(Config{Driver: DriverMemory})
	require.NoError(t, err)
	b, err := NewLocalProvider(Config{Driver: DriverMemory})
	require.NoError(t, err)
	ctx := tenant.WithTenant(t.Context(), "100001")
	key := "100001/20261109/123_image.png"
	link, err := a.PresignedGetURL(ctx, key, time.Minute)
	require.NoError(t, err)
	parsed, err := url.Parse(link)
	require.NoError(t, err)
	expires, err := strconv.ParseInt(parsed.Query().Get("X-Blade-Expires"), 10, 64)
	require.NoError(t, err)
	signature := parsed.Query().Get("X-Blade-Signature")
	require.NoError(t, a.VerifyGetSignature(ctx, key, expires, signature))
	require.Error(t, b.VerifyGetSignature(ctx, key, expires, signature))
	require.Error(t, a.VerifyGetSignature(ctx, key+".png", expires, signature))
	require.Error(t, a.VerifyGetSignature(ctx, key, expires+1, signature))
	require.Error(t, a.VerifyGetSignature(ctx, "100002/20261109/123_image.png", expires, signature))
}
