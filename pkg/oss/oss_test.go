// Package oss 提供多租户隔离的统一对象存储抽象层单元测试。
package oss

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
)

// TestObjectKeyReturnsLocalizedFileTypeError 验证上传拒绝文案使用请求语言。
func TestObjectKeyReturnsLocalizedFileTypeError(t *testing.T) {
	ctx := i18n.WithLocale(t.Context(), i18n.LocaleEN)
	_, err := BuildTenantObjectKey(ctx, "fixture.exe")
	if err == nil || !strings.Contains(err.Error(), "Unsupported file type") {
		t.Fatalf("unexpected file type error: %v", err)
	}
}

func TestBuildTenantObjectKey_TenantIsolationAndSecurity(t *testing.T) {
	// 1. 默认租户 (000000)
	keyDefault, err := BuildTenantObjectKey(context.Background(), "avatar.png")
	if err != nil {
		t.Fatalf("expected nil error for valid png, got: %v", err)
	}
	if !strings.HasPrefix(keyDefault, "000000/") {
		t.Fatalf("expected default tenant prefix '000000/', got: %s", keyDefault)
	}
	if !strings.HasSuffix(keyDefault, "_avatar.png") {
		t.Fatalf("expected suffix '_avatar.png', got: %s", keyDefault)
	}

	// 2. 指定租户隔离 (888888)
	ctxTenant := tenant.WithTenant(context.Background(), "888888")
	keyTenant, err := BuildTenantObjectKey(ctxTenant, "report.pdf")
	if err != nil {
		t.Fatalf("expected nil error for valid pdf, got: %v", err)
	}
	if !strings.HasPrefix(keyTenant, "888888/") {
		t.Fatalf("expected tenant prefix '888888/', got: %s", keyTenant)
	}
	if !strings.HasSuffix(keyTenant, "_report.pdf") {
		t.Fatalf("expected suffix '_report.pdf', got: %s", keyTenant)
	}

	// 3. 路径穿越攻击防护 (Unix 与 Windows 风格路径)
	traversalInputs := []string{
		"../../../etc/passwd.txt",
		"..\\..\\windows\\win.txt",
		"/var/www/uploads/../../secret.jpg",
	}
	for _, input := range traversalInputs {
		key, err := BuildTenantObjectKey(ctxTenant, input)
		if err != nil {
			t.Fatalf("expected sanitized filename for %q, got error: %v", input, err)
		}
		if strings.Contains(key, "..") {
			t.Fatalf("object key %q still contains path traversal segment for input %q", key, input)
		}
		parts := strings.Split(key, "/")
		if len(parts) != 3 {
			t.Fatalf("expected exactly 3 path segments <tenant>/<date>/<id_file>, got %d in %q", len(parts), key)
		}
	}

	// 4. 非法扩展名拦截 (.exe, .sh, .php, .jsp, 无扩展名)
	forbiddenFiles := []string{
		"malware.exe",
		"shell.sh",
		"backdoor.php",
		"hack.jsp",
		"no_extension_file",
		"../..",
		"",
	}
	for _, badFile := range forbiddenFiles {
		_, err := BuildTenantObjectKey(ctxTenant, badFile)
		if err == nil {
			t.Fatalf("expected error for forbidden filename %q, got nil", badFile)
		}
		ce, ok := err.(*xerr.CodeError)
		if !ok || ce.Code != xerr.RequestParamError {
			t.Fatalf("expected RequestParamError(400) for %q, got: %v", badFile, err)
		}
	}
}

func TestNewProvider_RejectsUnsupportedDrivers(t *testing.T) {
	unsupported := []string{"", "local", "LOCAL", "memory", "Memory", "ftp", "unknown"}
	for _, driver := range unsupported {
		p, err := NewProvider(Config{
			Driver:               driver,
			Endpoint:             "http://127.0.0.1:9000",
			AccessKey:            "test-ak",
			SecretKey:            "test-sk",
			BucketName:           "blade",
			AllowPrivateEndpoint: true,
		})
		if p != nil || err == nil {
			t.Fatalf("NewProvider(%q) expected error and nil provider, got provider=%v err=%v", driver, p, err)
		}
		ce, ok := err.(*xerr.CodeError)
		if !ok || ce.Code != xerr.RequestParamError {
			t.Fatalf("NewProvider(%q) expected RequestParamError(400), got %v", driver, err)
		}
	}

	// NewS3Provider 显式拒绝 local / memory 等非 S3 驱动
	for _, driver := range []string{"local", "memory", "unknown"} {
		p, err := NewS3Provider(Config{
			Driver:               driver,
			Endpoint:             "http://127.0.0.1:9000",
			AccessKey:            "test-ak",
			SecretKey:            "test-sk",
			BucketName:           "blade",
			AllowPrivateEndpoint: true,
		})
		if p != nil || err == nil {
			t.Fatalf("NewS3Provider(%q) expected error and nil provider, got provider=%v err=%v", driver, p, err)
		}
		ce, ok := err.(*xerr.CodeError)
		if !ok || ce.Code != xerr.RequestParamError {
			t.Fatalf("NewS3Provider(%q) expected RequestParamError(400), got %v", driver, err)
		}
	}

	// NewS3Provider 允许空 Driver 自动归入 DriverS3
	p, err := NewS3Provider(Config{
		Endpoint:             "http://127.0.0.1:9000",
		AccessKey:            "test-ak",
		SecretKey:            "test-sk",
		BucketName:           "blade",
		AllowPrivateEndpoint: true,
	})
	if err != nil || p == nil || p.cfg.Driver != DriverS3 {
		t.Fatalf("NewS3Provider with empty driver expected DriverS3, got p=%+v err=%v", p, err)
	}
}

func TestS3Provider_WithMockS3Server(t *testing.T) {
	var (
		mu      sync.Mutex
		storage = make(map[string][]byte)
	)

	// 构建模拟 MinIO / S3 服务端，校验 AWS Signature V4 请求头与方法
	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		amzDate := r.Header.Get("X-Amz-Date")
		contentSha := r.Header.Get("X-Amz-Content-Sha256")

		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=test-ak/") ||
			!strings.Contains(auth, "SignedHeaders=") ||
			!strings.Contains(auth, "Signature=") ||
			amzDate == "" || contentSha == "" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("Invalid AWS4 signature headers"))
			return
		}

		mu.Lock()
		defer mu.Unlock()

		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			// 校验负载 SHA256 与 X-Amz-Content-Sha256 完全一致
			if sha256Hex(body) != contentSha {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte("X-Amz-Content-Sha256 mismatch"))
				return
			}
			storage[r.URL.Path] = body
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			data, ok := storage[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		case http.MethodDelete:
			delete(storage, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer mockS3.Close()

	provider, err := NewProvider(Config{
		Driver:               DriverMinIO,
		Endpoint:             mockS3.URL,
		AccessKey:            "test-ak",
		SecretKey:            "test-sk",
		BucketName:           "blade-bucket",
		Region:               "us-east-1",
		AllowPrivateEndpoint: true,
	})
	if err != nil {
		t.Fatalf("NewProvider S3 failed: %v", err)
	}

	ctx := tenant.WithTenant(context.Background(), "200002")
	imgData := []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}

	// 1. PutObject
	ossFile, err := provider.PutObject(ctx, "logo.png", bytes.NewReader(imgData), int64(len(imgData)), "image/png")
	if err != nil {
		t.Fatalf("S3 PutObject failed: %v", err)
	}
	if !strings.HasPrefix(ossFile.Name, "200002/") || !strings.HasSuffix(ossFile.Name, "_logo.png") {
		t.Fatalf("unexpected S3 object key: %s", ossFile.Name)
	}
	if ossFile.Domain != mockS3.URL {
		t.Fatalf("expected domain %s, got %s", mockS3.URL, ossFile.Domain)
	}

	// 2. GetObject
	rc, err := provider.GetObject(ctx, ossFile.Name)
	if err != nil {
		t.Fatalf("S3 GetObject failed: %v", err)
	}
	downloaded, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(downloaded, imgData) {
		t.Fatalf("S3 GetObject data mismatch")
	}

	// 3. PresignedPutURL & PresignedGetURL (校验 AWS4-HMAC-SHA256 查询参数)
	putKey, putURL, err := provider.PresignedPutURL(ctx, "banner.webp", 15*time.Minute)
	if err != nil {
		t.Fatalf("S3 PresignedPutURL failed: %v", err)
	}
	if !strings.HasPrefix(putKey, "200002/") {
		t.Fatalf("expected tenant prefix in presigned putKey, got %s", putKey)
	}
	parsedPut, err := url.Parse(putURL)
	if err != nil {
		t.Fatalf("failed to parse presigned put URL: %v", err)
	}
	q := parsedPut.Query()
	if q.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" ||
		!strings.HasPrefix(q.Get("X-Amz-Credential"), "test-ak/") ||
		q.Get("X-Amz-Expires") != "900" ||
		q.Get("X-Amz-SignedHeaders") != "host" ||
		len(q.Get("X-Amz-Signature")) != 64 {
		t.Fatalf("invalid S3 presigned PUT query params: %s", putURL)
	}

	getURL, err := provider.PresignedGetURL(ctx, ossFile.Name, 5*time.Minute)
	if err != nil {
		t.Fatalf("S3 PresignedGetURL failed: %v", err)
	}
	parsedGet, err := url.Parse(getURL)
	if err != nil || parsedGet.Query().Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" {
		t.Fatalf("invalid S3 presigned GET URL: %s", getURL)
	}

	// 4. DeleteObject & 验证 404
	if err := provider.DeleteObject(ctx, ossFile.Name); err != nil {
		t.Fatalf("S3 DeleteObject failed: %v", err)
	}
	_, err = provider.GetObject(ctx, ossFile.Name)
	if err == nil {
		t.Fatalf("expected NotFound error after S3 DeleteObject, got nil")
	}
	if ce, ok := err.(*xerr.CodeError); !ok || ce.Code != xerr.NotFound {
		t.Fatalf("expected xerr.NotFound(404), got %v", err)
	}
}

func TestS3Provider_StreamingLargeSeekableAndNonSeekable(t *testing.T) {
	var (
		mu      sync.Mutex
		storage = make(map[string][]byte)
	)
	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentSha := r.Header.Get("X-Amz-Content-Sha256")
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if sha256Hex(body) != contentSha {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte("X-Amz-Content-Sha256 mismatch"))
				return
			}
			mu.Lock()
			storage[r.URL.Path] = body
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			data, ok := storage[r.URL.Path]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte("<Error><Code>NoSuchKey</Code></Error>"))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		}
	}))
	defer mockS3.Close()

	provider, err := NewS3Provider(Config{
		Driver:               DriverMinIO,
		Endpoint:             mockS3.URL,
		AccessKey:            "test-ak",
		SecretKey:            "test-sk",
		BucketName:           "blade-bucket",
		MaxFileSize:          2 * 1024 * 1024,
		AllowPrivateEndpoint: true,
	})
	if err != nil {
		t.Fatalf("NewS3Provider failed: %v", err)
	}
	tr, ok := provider.httpClient.Transport.(*http.Transport)
	if !ok || tr.MaxIdleConnsPerHost != 64 {
		t.Fatalf("expected S3 transport MaxIdleConnsPerHost=64, got %+v", provider.httpClient.Transport)
	}

	ctx := tenant.WithTenant(context.Background(), "200002")
	largePayload := bytes.Repeat([]byte("S3-STREAM-"), 80*1024) // ~800 KiB > 512 KiB threshold

	// 1. Seekable 流上传（io.ReadSeeker）
	fSeek, err := provider.PutObject(ctx, "seekable.txt", bytes.NewReader(largePayload), int64(len(largePayload)), "text/plain")
	if err != nil {
		t.Fatalf("seekable S3 PutObject failed: %v", err)
	}
	if fSeek.Size != int64(len(largePayload)) {
		t.Fatalf("expected size %d, got %d", len(largePayload), fSeek.Size)
	}

	// 2. Non-seekable 流上传（io.Pipe / struct{io.Reader}）
	nonSeekReader := struct{ io.Reader }{Reader: bytes.NewReader(largePayload)}
	fStream, err := provider.PutObject(ctx, "stream.txt", nonSeekReader, -1, "text/plain")
	if err != nil {
		t.Fatalf("non-seekable S3 PutObject failed: %v", err)
	}
	rc, err := provider.GetObject(ctx, fStream.Name)
	if err != nil {
		t.Fatalf("GetObject failed: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(got, largePayload) {
		t.Fatalf("downloaded payload mismatch (got=%d want=%d)", len(got), len(largePayload))
	}

	// 3. 非 Seekable 超限流应被拦截（2MB+）
	oversize := struct{ io.Reader }{Reader: bytes.NewReader(bytes.Repeat([]byte("X"), 2*1024*1024+10))}
	if _, err := provider.PutObject(ctx, "oversize.txt", oversize, -1, "text/plain"); err == nil {
		t.Fatal("expected oversized non-seekable stream to be rejected")
	}
}

// TestS3Provider_RequiresCredentials 验证 S3/MinIO 驱动不再静默填充默认 minioadmin 凭据。
func TestS3Provider_RequiresCredentials(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{
			name: "s3 missing accessKey",
			cfg: Config{
				Driver:    DriverS3,
				Endpoint:  "http://127.0.0.1:9000",
				AccessKey: "   ",
				SecretKey: "test-sk",
			},
		},
		{
			name: "s3 missing secretKey",
			cfg: Config{
				Driver:    DriverS3,
				Endpoint:  "http://127.0.0.1:9000",
				AccessKey: "test-ak",
				SecretKey: "",
			},
		},
		{
			name: "minio missing both credentials",
			cfg: Config{
				Driver:   DriverMinIO,
				Endpoint: "http://127.0.0.1:9000",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s3p, s3Err := NewS3Provider(tc.cfg)
			if s3p != nil || s3Err == nil {
				t.Fatalf("NewS3Provider expected nil provider and error, got provider=%v err=%v", s3p, s3Err)
			}
			_, err := NewProvider(tc.cfg)
			if err == nil {
				t.Fatalf("NewProvider expected error for missing S3/MinIO credentials, got nil")
			}
			ce, ok := err.(*xerr.CodeError)
			if !ok || ce.Code != xerr.RequestParamError {
				t.Fatalf("expected RequestParamError(400), got %v", err)
			}
		})
	}
}

func FuzzBuildTenantObjectKey_NoPathTraversal(f *testing.F) {
	f.Add("000000", "avatar.png")
	f.Add("../../etc", "../../../passwd.txt")
	f.Add("100001\x00evil", "..\\..\\win\\system.pdf")
	f.Add("   ", "bad:*?\"<>|.jpg")

	f.Fuzz(func(t *testing.T, tenantID string, filename string) {
		ctx := tenant.WithTenant(context.Background(), tenantID)
		key, err := BuildTenantObjectKey(ctx, filename)
		if err == nil {
			if strings.Contains(key, "..") || strings.Contains(key, "\\") || strings.ContainsRune(key, '\x00') {
				t.Fatalf("unsafe object key generated: %q for tenant=%q file=%q", key, tenantID, filename)
			}
			parts := strings.Split(key, "/")
			if len(parts) != 3 {
				t.Fatalf("expected 3 segments in object key %q, got %d", key, len(parts))
			}
		}
	})
}

func TestS3Provider_StatObject_HeadAndETag(t *testing.T) {
	ctx := tenant.WithTenant(context.Background(), "200002")

	// S3Provider.StatObject 必须发起 HTTP HEAD（零 GET 传输），正确映射 200 / 404 与 ETag 规范化。
	var headCalls, getCalls atomic.Int32
	type statFixture struct {
		data []byte
		etag string
	}
	storage := map[string]statFixture{
		"/blade-bucket/200002/20261210/1_cover.png":  {data: []byte("png-bytes"), etag: `"d41d8cd98f00b204e9800998ecf8427e"`},
		"/blade-bucket/200002/20261210/2_padded.png": {data: []byte("padded"), etag: `  " abcdef123456-2 "  `},
		"/blade-bucket/200002/20261210/3_raw.png":    {data: []byte("raw"), etag: `plain-etag`},
		"/blade-bucket/200002/20261210/4_empty.png":  {data: []byte("empty"), etag: `""`},
	}
	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			headCalls.Add(1)
			item, ok := storage[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(item.data)))
			if item.etag != "" {
				w.Header().Set("ETag", item.etag)
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			getCalls.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer mockS3.Close()

	s3p, err := NewS3Provider(Config{
		Driver:               DriverS3,
		Endpoint:             mockS3.URL,
		AccessKey:            "test-ak",
		SecretKey:            "test-sk",
		BucketName:           "blade-bucket",
		AllowPrivateEndpoint: true,
	})
	if err != nil {
		t.Fatalf("NewS3Provider failed: %v", err)
	}

	info, err := s3p.StatObject(ctx, "200002/20261210/1_cover.png")
	if err != nil || info == nil || info.Size != 9 || info.ContentType != "image/png" || info.ETag != "d41d8cd98f00b204e9800998ecf8427e" {
		t.Fatalf("S3 StatObject unexpected: info=%+v err=%v", info, err)
	}
	infoPadded, err := s3p.StatObject(ctx, "200002/20261210/2_padded.png")
	if err != nil || infoPadded == nil || infoPadded.ETag != "abcdef123456-2" {
		t.Fatalf("S3 StatObject padded ETag unexpected: info=%+v err=%v", infoPadded, err)
	}
	infoRaw, err := s3p.StatObject(ctx, "200002/20261210/3_raw.png")
	if err != nil || infoRaw == nil || infoRaw.ETag != "plain-etag" {
		t.Fatalf("S3 StatObject raw ETag unexpected: info=%+v err=%v", infoRaw, err)
	}
	infoEmpty, err := s3p.StatObject(ctx, "200002/20261210/4_empty.png")
	if err != nil || infoEmpty == nil || infoEmpty.ETag != "" {
		t.Fatalf("S3 StatObject empty ETag unexpected: info=%+v err=%v", infoEmpty, err)
	}
	if _, err := s3p.StatObject(ctx, "200002/20261210/missing.png"); err == nil {
		t.Fatalf("expected 404 error from S3 StatObject")
	}
	if headCalls.Load() != 5 || getCalls.Load() != 0 {
		t.Fatalf("expected 5 HEAD calls and 0 GET calls, got head=%d get=%d", headCalls.Load(), getCalls.Load())
	}
}
