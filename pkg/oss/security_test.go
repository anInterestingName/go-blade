package oss

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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

func TestS3Provider_PutObjectSizeAndContentTypeGuards(t *testing.T) {
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer mockSrv.Close()

	p, err := NewS3Provider(Config{
		Driver:               DriverMinIO,
		Endpoint:             mockSrv.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "bucket",
		MaxFileSize:          1024,
		AllowPrivateEndpoint: true,
	})
	require.NoError(t, err)

	ctx := tenant.WithTenant(t.Context(), "100001")

	// 声明超限与伪造小 size 实际流超限均被拦截
	oversize := bytes.Repeat([]byte("a"), 2048)
	_, err = p.PutObject(ctx, "big.txt", bytes.NewReader(oversize), int64(len(oversize)), "text/plain")
	require.Error(t, err)
	ce, ok := err.(*xerr.CodeError)
	require.True(t, ok)
	require.Equal(t, xerr.RequestParamError, ce.Code)

	_, err = p.PutObject(ctx, "spoof.txt", bytes.NewReader(oversize), 10, "text/plain")
	require.Error(t, err)

	// 路径穿越被安全清理且按真实魔数覆盖伪造客户端 MIME
	pdf := []byte("%PDF-1.4\n1 0 obj\n<<>>\nendobj\n")
	f, err := p.PutObject(ctx, "doc.pdf", bytes.NewReader(pdf), int64(len(pdf)), "text/html")
	require.NoError(t, err)
	require.Equal(t, "application/pdf", f.ContentType)

	// GetObject 路径穿越拦截
	_, err = p.GetObject(ctx, "../../etc/passwd")
	require.Error(t, err)
}
