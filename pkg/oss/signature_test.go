// Package oss 验证本地存储签名不会依赖公开的缺省密钥。
package oss

import (
	"bytes"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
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

// TestLocalProvider_PresignedGetURLWithOptions_And_ReadObjectHead 验证 LocalProvider 的 4/5 段签名向后兼容性及 ReadObjectHead。
func TestLocalProvider_PresignedGetURLWithOptions_And_ReadObjectHead(t *testing.T) {
	ctx := tenant.WithTenant(t.Context(), "100001")
	otherCtx := tenant.WithTenant(t.Context(), "100002")

	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{
			name: "memory",
			cfg:  Config{Driver: DriverMemory, PublicEndpoint: "https://files.example.com/static/"},
		},
		{
			name: "filesystem",
			cfg:  Config{Driver: DriverLocal, BaseDir: t.TempDir(), PublicEndpoint: "https://files.example.com/static/"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := NewLocalProvider(tc.cfg)
			require.NoError(t, err)

			// 确认 LocalProvider 不实现 DirectPresigner（供 BE-03/BE-04 分流 proxy vs presigned_put）
			var asProvider Provider = p
			_, isDirect := asProvider.(DirectPresigner)
			require.False(t, isDirect)

			content := append([]byte("%PDF-1.7\n"), bytes.Repeat([]byte("X"), 1024)...)
			up, err := p.PutObject(ctx, "manual.pdf", bytes.NewReader(content), int64(len(content)), "application/pdf")
			require.NoError(t, err)

			// 1. ReadObjectHead 有界读取与越权/缺失校验
			head, err := p.ReadObjectHead(ctx, up.Name, 512)
			require.NoError(t, err)
			require.Len(t, head, 512)
			require.Equal(t, content[:512], head)

			// 读取超过实际长度时返回全部内容
			smallHead, err := p.ReadObjectHead(ctx, up.Name, 4096)
			require.NoError(t, err)
			require.Equal(t, content, smallHead)

			_, err = p.ReadObjectHead(ctx, "100001/20261210/missing.pdf", 512)
			require.Error(t, err)
			ce, ok := err.(*xerr.CodeError)
			require.True(t, ok)
			require.Equal(t, xerr.NotFound, ce.Code)

			_, err = p.ReadObjectHead(otherCtx, up.Name, 512)
			require.Error(t, err)

			// 2. disposition == "" 与 "inline" 保持 4 段 HMAC 签名（无 download=1）
			linkDefault, err := p.PresignedGetURLWithOptions(ctx, up.Name, time.Minute, PresignGetOptions{})
			require.NoError(t, err)
			require.True(t, strings.HasPrefix(linkDefault, "https://files.example.com/static/"))
			uDef, err := url.Parse(linkDefault)
			require.NoError(t, err)
			require.Empty(t, uDef.Query().Get("download"))
			expDef, err := strconv.ParseInt(uDef.Query().Get("X-Blade-Expires"), 10, 64)
			require.NoError(t, err)
			sigDef := uDef.Query().Get("X-Blade-Signature")
			require.NoError(t, p.VerifyGetSignature(ctx, up.Name, expDef, sigDef))
			require.NoError(t, p.VerifyGetSignatureWithDisposition(ctx, up.Name, expDef, sigDef, ""))
			require.NoError(t, p.VerifyGetSignatureWithDisposition(ctx, up.Name, expDef, sigDef, "inline"))
			require.Error(t, p.VerifyGetSignatureWithDisposition(ctx, up.Name, expDef, sigDef, "attachment"))

			linkInline, err := p.PresignedGetURLWithOptions(ctx, up.Name, time.Minute, PresignGetOptions{ResponseContentDisposition: "inline"})
			require.NoError(t, err)
			uInline, err := url.Parse(linkInline)
			require.NoError(t, err)
			require.Empty(t, uInline.Query().Get("download"))
			expInline, err := strconv.ParseInt(uInline.Query().Get("X-Blade-Expires"), 10, 64)
			require.NoError(t, err)
			sigInline := uInline.Query().Get("X-Blade-Signature")
			require.NoError(t, p.VerifyGetSignature(ctx, up.Name, expInline, sigInline))
			require.Error(t, p.VerifyGetSignatureWithDisposition(ctx, up.Name, expInline, sigInline, "attachment"))

			// 3. disposition == "attachment" 附带 download=1 且绑定 5 段签名
			linkAtt, err := p.PresignedGetURLWithOptions(ctx, up.Name, time.Minute, PresignGetOptions{ResponseContentDisposition: "attachment"})
			require.NoError(t, err)
			uAtt, err := url.Parse(linkAtt)
			require.NoError(t, err)
			require.Equal(t, "1", uAtt.Query().Get("download"))
			expAtt, err := strconv.ParseInt(uAtt.Query().Get("X-Blade-Expires"), 10, 64)
			require.NoError(t, err)
			sigAtt := uAtt.Query().Get("X-Blade-Signature")
			require.NoError(t, p.VerifyGetSignatureWithDisposition(ctx, up.Name, expAtt, sigAtt, "attachment"))
			require.Error(t, p.VerifyGetSignature(ctx, up.Name, expAtt, sigAtt))
			require.Error(t, p.VerifyGetSignatureWithDisposition(ctx, up.Name, expAtt, sigAtt, ""))
			require.Error(t, p.VerifyGetSignatureWithDisposition(ctx, up.Name, expAtt, sigAtt, "inline"))
			require.Error(t, p.VerifyGetSignatureWithDisposition(otherCtx, up.Name, expAtt, sigAtt, "attachment"))
		})
	}
}
