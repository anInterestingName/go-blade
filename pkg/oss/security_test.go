package oss

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

func TestResolveContentType_IgnoresClientMIMEAndChecksMagic(t *testing.T) {
	pngBytes := []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D}
	pdfBytes := []byte("%PDF-1.7\n1 0 obj\n<<>>\nendobj\n")
	htmlBytes := []byte("<!DOCTYPE html><html><script>alert(1)</script></html>")

	require.Equal(t, "application/pdf", resolveContentType("text/html", "report.pdf", pdfBytes))
	require.Equal(t, "application/octet-stream", resolveContentType("application/pdf", "evil.pdf", htmlBytes))
	require.Equal(t, "image/png", resolveContentType("text/html", "avatar.png", pngBytes))
	require.Equal(t, "application/octet-stream", resolveContentType("image/png", "fake.png", htmlBytes))
	require.Equal(t, "application/octet-stream", resolveContentType("text/html", "note.txt", htmlBytes))
	require.Equal(t, "application/octet-stream", resolveContentType("image/svg+xml", "icon.svg", []byte("<svg onload=alert(1)>")))
	require.Equal(t, "application/pdf", ResolveSafeContentType("text/html", "report.pdf", pdfBytes))
	require.Equal(t, "image/png", ResolveSafeContentType("text/html", "avatar.png", pngBytes))
	require.Equal(t, "application/octet-stream", ResolveSafeContentType("image/png", "fake.png", htmlBytes))
}

func TestS3Provider_SSRFAndRedirectBlocked(t *testing.T) {
	for _, blocked := range []string{
		"http://127.0.0.1:9000",
		"http://localhost:9000",
		"http://10.0.0.8:9000",
		"http://169.254.169.254",
		"http://[fe80::1]:9000",
	} {
		_, err := NewS3Provider(Config{
			Driver:     DriverMinIO,
			Endpoint:   blocked,
			AccessKey:  "ak",
			SecretKey:  "sk",
			BucketName: "bucket",
		})
		require.Error(t, err, "expected SSRF blocked for %s", blocked)
	}

	// AllowPrivateEndpoint 仍硬阻断云元数据与链路本地地址
	for _, alwaysBlocked := range []string{"http://169.254.169.254", "http://[fe80::1]:9000", "http://100.100.100.200"} {
		_, err := NewS3Provider(Config{
			Driver:               DriverMinIO,
			Endpoint:             alwaysBlocked,
			AccessKey:            "ak",
			SecretKey:            "sk",
			BucketName:           "bucket",
			AllowPrivateEndpoint: true,
		})
		require.Error(t, err, "metadata/link-local must stay blocked: %s", alwaysBlocked)
	}

	// 拒绝 3xx 重定向
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer redirectSrv.Close()

	p, err := NewS3Provider(Config{
		Driver:               DriverMinIO,
		Endpoint:             redirectSrv.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "bucket",
		AllowPrivateEndpoint: true,
	})
	require.NoError(t, err)
	ctx := tenant.WithTenant(t.Context(), "100001")
	_, err = p.PutObject(ctx, "hello.txt", strings.NewReader("hi"), 2, "text/plain")
	require.Error(t, err)
	require.Contains(t, err.Error(), "重定向")
}

func TestLocalProvider_RootSandboxAndPresignBounds(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()

	// 未配置 AllowedLocalRoot 但 RequireLocalRoot=true 时拒绝
	_, err := NewLocalProvider(Config{
		Driver:           DriverLocal,
		BaseDir:          filepath.Join(root, "sub"),
		SecretKey:        "secret",
		RequireLocalRoot: true,
	})
	require.Error(t, err)

	// 根目录自身或外部路径或 .. 穿越均拒绝
	for _, badDir := range []string{
		root,
		outside,
		filepath.Join(root, "..", filepath.Base(outside)),
	} {
		_, err = NewLocalProvider(Config{
			Driver:           DriverLocal,
			BaseDir:          badDir,
			AllowedLocalRoot: root,
			RequireLocalRoot: true,
			SecretKey:        "secret",
		})
		require.Error(t, err, "expected sandbox rejection for %s", badDir)
	}

	// 符号链接逃逸拒绝
	symlinkPath := filepath.Join(root, "escape-link")
	if symErr := os.Symlink(outside, symlinkPath); symErr == nil {
		_, err = NewLocalProvider(Config{
			Driver:           DriverLocal,
			BaseDir:          filepath.Join(symlinkPath, "nested"),
			AllowedLocalRoot: root,
			RequireLocalRoot: true,
			SecretKey:        "secret",
		})
		require.Error(t, err, "symlink escape must be rejected")
	}

	// 合法子目录允许并校验预签名有效期上下界
	validSub := filepath.Join(root, "tenant-a")
	p, err := NewLocalProvider(Config{
		Driver:           DriverLocal,
		BaseDir:          validSub,
		AllowedLocalRoot: root,
		RequireLocalRoot: true,
		SecretKey:        "secret",
	})
	require.NoError(t, err)

	ctx := tenant.WithTenant(t.Context(), "100001")
	_, _, err = p.PresignedPutURL(ctx, "a.txt", -time.Second)
	require.Error(t, err)
	ce, ok := err.(*xerr.CodeError)
	require.True(t, ok)
	require.Equal(t, xerr.RequestParamError, ce.Code)

	_, _, err = p.PresignedPutURL(ctx, "a.txt", MaxPresignExpires+time.Second)
	require.Error(t, err)
	_, _, err = p.PresignedPutURL(ctx, "a.txt", MaxPresignExpires)
	require.NoError(t, err)

	pdf := []byte("%PDF-1.4\n1 0 obj\n<<>>\nendobj\n")
	f, err := p.PutObject(ctx, "doc.pdf", bytes.NewReader(pdf), int64(len(pdf)), "text/html")
	require.NoError(t, err)
	require.Equal(t, "application/pdf", f.ContentType)
}
