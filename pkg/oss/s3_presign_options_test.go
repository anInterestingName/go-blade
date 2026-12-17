package oss

import (
	"bytes"
	"crypto/hmac"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

// verifyPresignedSigV4 独立重算 AWS SigV4 Query 签名，用于测试端验证生成的预签名 URL 完全符合规范。
func verifyPresignedSigV4(t *testing.T, r *http.Request, accessKey, secretKey, region string) {
	t.Helper()
	q := r.URL.Query()
	require.Equal(t, awsV4Algorithm, q.Get("X-Amz-Algorithm"))

	credParts := strings.Split(q.Get("X-Amz-Credential"), "/")
	require.Len(t, credParts, 5)
	require.Equal(t, accessKey, credParts[0])
	dateStamp := credParts[1]
	require.Equal(t, region, credParts[2])
	require.Equal(t, awsV4Service, credParts[3])
	require.Equal(t, awsV4RequestType, credParts[4])

	signedHeadersStr := q.Get("X-Amz-SignedHeaders")
	require.NotEmpty(t, signedHeadersStr)
	signedHeaders := strings.Split(signedHeadersStr, ";")

	var canonicalHeaders strings.Builder
	for _, h := range signedHeaders {
		var val string
		switch h {
		case "host":
			val = r.Host
		case "content-length":
			if r.ContentLength >= 0 {
				val = strconv.FormatInt(r.ContentLength, 10)
			} else {
				val = r.Header.Get("Content-Length")
			}
		default:
			val = r.Header.Get(h)
		}
		canonicalHeaders.WriteString(h)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(strings.TrimSpace(val))
		canonicalHeaders.WriteByte('\n')
	}

	qWithoutSig := url.Values{}
	for k, vs := range q {
		if k == "X-Amz-Signature" {
			continue
		}
		for _, v := range vs {
			qWithoutSig.Add(k, v)
		}
	}
	canonicalQuery := buildCanonicalQueryString(qWithoutSig)
	canonicalURI := escapeObjectKeyPath(r.URL.Path)

	canonicalRequest := strings.Join([]string{
		r.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders.String(),
		signedHeadersStr,
		unsignedPayload,
	}, "\n")

	amzDate := q.Get("X-Amz-Date")
	credentialScope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, awsV4Service, awsV4RequestType)
	stringToSign := strings.Join([]string{
		awsV4Algorithm,
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := deriveSigningKey(secretKey, dateStamp, region, awsV4Service)
	expectedSig := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))
	require.True(t, hmac.Equal([]byte(expectedSig), []byte(q.Get("X-Amz-Signature"))), "presigned SigV4 mismatch\ncanonicalRequest:\n%s", canonicalRequest)
}

func TestConfig_NormalizeAndPublicEndpointValidation(t *testing.T) {
	// 空 Driver 不再隐式回落为 local 或 memory
	require.Empty(t, (Config{}).normalize().Driver)

	// 默认 UsePathStyle=true, DirectMaxFileSize=100MiB, PublicEndpoint 回落至 Endpoint
	cfg := (Config{
		Driver:   DriverS3,
		Endpoint: "http://minio-internal:9000/",
	}).normalize()
	require.Equal(t, "http://minio-internal:9000", cfg.Endpoint)
	require.Equal(t, "http://minio-internal:9000", cfg.PublicEndpoint)
	require.NotNil(t, cfg.UsePathStyle)
	require.True(t, *cfg.UsePathStyle)
	require.True(t, cfg.UsePathStyleEnabled())
	require.Equal(t, DefaultDirectMaxFileSize, cfg.DirectMaxFileSize)

	// 超出 500MiB 封顶为 500MiB；显式 UsePathStyle=false 不被覆盖且不共享外部指针
	flagFalse := false
	capped := (Config{
		Driver:            DriverS3,
		Endpoint:          "https://s3.internal:9000",
		PublicEndpoint:    "https://cdn.example.com/",
		UsePathStyle:      &flagFalse,
		DirectMaxFileSize: 600 * 1024 * 1024,
	}).normalize()
	flagFalse = true // 修改原变量不应影响 normalized
	require.False(t, capped.UsePathStyleEnabled())
	require.Equal(t, MaxDirectMaxFileSize, capped.DirectMaxFileSize)
	require.Equal(t, "https://cdn.example.com", capped.PublicEndpoint)

	// 非法 PublicEndpoint 必须返回 xerr.ResourcePublicEndpointInvalid (48510)
	invalidPublics := []string{
		"ftp://cdn.example.com",
		"javascript:alert(1)",
		"https://user:pass@cdn.example.com",
		"https://cdn.example.com?foo=bar",
		"https://cdn.example.com?",
		"https://cdn.example.com#section",
		"https://cdn.example.com#",
		"https://cdn.example.com:99999",
		"http://",
		"https://bad host.example.com",
		"https://cdn.example.com\nX-Inject: 1",
	}
	for _, bad := range invalidPublics {
		for _, driver := range []string{DriverS3, DriverMinIO} {
			_, err := NewProvider(Config{
				Driver:               driver,
				Endpoint:             "http://127.0.0.1:9000",
				PublicEndpoint:       bad,
				AccessKey:            "ak",
				SecretKey:            "sk",
				BucketName:           "bucket",
				AllowPrivateEndpoint: true,
			})
			require.Error(t, err, "expected error for publicEndpoint=%q driver=%s", bad, driver)
			ce, ok := err.(*xerr.CodeError)
			require.True(t, ok, "expected *xerr.CodeError for %q, got %T: %v", bad, err, err)
			require.Equal(t, xerr.ResourcePublicEndpointInvalid, ce.Code, "unexpected code for %q", bad)
		}
	}
}

func TestS3Provider_PublicEndpointIsolationAndPresignOptions(t *testing.T) {
	ctx := tenant.WithTenant(t.Context(), "300001")
	var internalCalls atomic.Int32
	mockInternal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		internalCalls.Add(1)
		switch r.Method {
		case http.MethodPut:
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			w.Header().Set("Content-Type", "application/pdf")
			w.Header().Set("Content-Length", "1024")
			w.Header().Set("ETag", `"deadbeef0123456789abcdef01234567"`)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer mockInternal.Close()

	p, err := NewS3Provider(Config{
		Driver:               DriverMinIO,
		Endpoint:             mockInternal.URL,
		PublicEndpoint:       "HTTPS://oss.example.com:8443/storage/",
		AccessKey:            "test-ak",
		SecretKey:            "test-sk",
		BucketName:           "blade-bucket",
		Region:               "ap-southeast-1",
		AllowPrivateEndpoint: true,
	})
	require.NoError(t, err)
	require.Equal(t, "https://oss.example.com:8443/storage", p.cfg.PublicEndpoint)

	// 1. 服务端内部调用（PutObject / StatObject / DeleteObject）仍走内网 Endpoint
	up, err := p.PutObject(ctx, "report.pdf", strings.NewReader("%PDF-1.7\n"), 9, "application/pdf")
	require.NoError(t, err)
	require.Equal(t, mockInternal.URL, up.Domain)
	info, err := p.StatObject(ctx, up.Name)
	require.NoError(t, err)
	require.Equal(t, "deadbeef0123456789abcdef01234567", info.ETag)
	require.NoError(t, p.DeleteObject(ctx, up.Name))
	require.Equal(t, int32(3), internalCalls.Load())

	// 2. PresignedPutURLWithOptions：使用 PublicEndpoint，且签入 content-length;host
	putKey, putURL, reqHeaders, err := p.PresignedPutURLWithOptions(ctx, "archive.zip", 10*time.Minute, PresignPutOptions{
		ContentLength: 4096,
	})
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(putKey, "300001/"))
	require.Equal(t, map[string]string{"content-length": "4096"}, reqHeaders)

	parsedPut, err := url.Parse(putURL)
	require.NoError(t, err)
	require.Equal(t, "https", parsedPut.Scheme)
	require.Equal(t, "oss.example.com:8443", parsedPut.Host)
	require.Equal(t, "/storage/blade-bucket/"+putKey, parsedPut.Path)
	require.Equal(t, "content-length;host", parsedPut.Query().Get("X-Amz-SignedHeaders"))

	// 用虚拟请求校验 PublicEndpoint + content-length SigV4 签名数学正确性
	putReq, err := http.NewRequest(http.MethodPut, putURL, bytes.NewReader(make([]byte, 4096)))
	require.NoError(t, err)
	verifyPresignedSigV4(t, putReq, "test-ak", "test-sk", "ap-southeast-1")

	// 超过 DirectMaxFileSize 应被拒绝
	_, _, _, err = p.PresignedPutURLWithOptions(ctx, "huge.zip", 10*time.Minute, PresignPutOptions{
		ContentLength: DefaultDirectMaxFileSize + 1,
	})
	require.Error(t, err)

	// 3. PresignedGetURLWithOptions：签入 response-content-disposition（RFC 5987）与 response-content-type
	disp := "attachment; filename*=UTF-8''%E6%B5%8B%E8%AF%95%20%E6%8A%A5%E5%91%8A.pdf"
	getURL, err := p.PresignedGetURLWithOptions(ctx, up.Name, 5*time.Minute, PresignGetOptions{
		ResponseContentDisposition: disp,
		ResponseContentType:        "application/pdf",
	})
	require.NoError(t, err)
	parsedGet, err := url.Parse(getURL)
	require.NoError(t, err)
	require.Equal(t, "https", parsedGet.Scheme)
	require.Equal(t, "oss.example.com:8443", parsedGet.Host)
	require.Equal(t, disp, parsedGet.Query().Get("response-content-disposition"))
	require.Equal(t, "application/pdf", parsedGet.Query().Get("response-content-type"))

	getReq, err := http.NewRequest(http.MethodGet, getURL, nil)
	require.NoError(t, err)
	verifyPresignedSigV4(t, getReq, "test-ak", "test-sk", "ap-southeast-1")

	// 拒绝响应头换行注入
	_, err = p.PresignedGetURLWithOptions(ctx, up.Name, 5*time.Minute, PresignGetOptions{
		ResponseContentDisposition: "attachment\r\nX-Evil: 1",
	})
	require.Error(t, err)
}

func TestS3Provider_VirtualHostedStyle_And_LivePresignedPut(t *testing.T) {
	ctx := tenant.WithTenant(t.Context(), "300002")
	var gotHost, gotPath string
	var gotBody []byte

	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		gotPath = r.URL.Path
		verifyPresignedSigV4(t, r, "vh-ak", "vh-sk", "us-east-1")
		data, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		gotBody = data
		w.WriteHeader(http.StatusOK)
	}))
	defer mockS3.Close()

	usePathStyle := false
	p, err := NewS3Provider(Config{
		Driver:               DriverS3,
		Endpoint:             mockS3.URL,
		AccessKey:            "vh-ak",
		SecretKey:            "vh-sk",
		BucketName:           "my-bucket",
		Region:               "us-east-1",
		UsePathStyle:         &usePathStyle,
		AllowPrivateEndpoint: true,
	})
	require.NoError(t, err)

	key, putURL, reqHeaders, err := p.PresignedPutURLWithOptions(ctx, "hello.txt", 5*time.Minute, PresignPutOptions{
		ContentLength: 11,
	})
	require.NoError(t, err)
	require.Equal(t, "11", reqHeaders["content-length"])

	parsed, err := url.Parse(putURL)
	require.NoError(t, err)
	mockParsed, err := url.Parse(mockS3.URL)
	require.NoError(t, err)
	require.Equal(t, "my-bucket."+mockParsed.Host, parsed.Host)
	require.Equal(t, "/"+key, parsed.Path)

	// 将 Virtual-Hosted URL 重写至 mockS3 实际监听地址，同时保留 Host 头验证真实直传链路
	dialURL := *parsed
	dialURL.Host = mockParsed.Host
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, dialURL.String(), strings.NewReader("hello-world"))
	require.NoError(t, err)
	req.Host = parsed.Host
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "my-bucket."+mockParsed.Host, gotHost)
	require.Equal(t, "/"+key, gotPath)
	require.Equal(t, "hello-world", string(gotBody))
}

func TestS3Provider_UsePathStyleFalse_InternalRequestsHostAndURI(t *testing.T) {
	usePathStyle := false
	p, err := NewS3Provider(Config{
		Driver:               DriverS3,
		Endpoint:             "http://127.0.0.1:9000/s3",
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "bucket-a",
		UsePathStyle:         &usePathStyle,
		AllowPrivateEndpoint: true,
	})
	require.NoError(t, err)

	fullURL, canonicalURI, hostHeader := p.buildObjectURLFor(p.endpoint, "300003/20261210/1_a.txt")
	require.Equal(t, "bucket-a.127.0.0.1:9000", hostHeader)
	require.Equal(t, "/s3/300003/20261210/1_a.txt", canonicalURI)
	require.Equal(t, "http://bucket-a.127.0.0.1:9000/s3/300003/20261210/1_a.txt", fullURL)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, fullURL, nil)
	require.NoError(t, err)
	req.Host = hostHeader
	p.signRequestV4(req, canonicalURI, nil)
	require.Contains(t, req.Header.Get("Authorization"), "SignedHeaders=host;x-amz-content-sha256;x-amz-date")
}

func TestS3Provider_ReadObjectHead_Range206AndBounded200And416And404(t *testing.T) {
	ctx := tenant.WithTenant(t.Context(), "300004")
	fullContent := append([]byte("%PDF-1.7\n"), bytes.Repeat([]byte("A"), 2048)...)

	var mode atomic.Int32 // 0: 206 Range, 1: ignore Range return 200 full body, 2: 416 empty, 3: 404
	var lastRange string
	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodGet, r.Method)
		lastRange = r.Header.Get("Range")
		switch mode.Load() {
		case 0:
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-511/%d", len(fullContent)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(fullContent[:512])
		case 1:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(fullContent)
		case 2:
			w.Header().Set("Content-Range", "bytes */0")
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mockS3.Close()

	p, err := NewS3Provider(Config{
		Driver:               DriverMinIO,
		Endpoint:             mockS3.URL,
		PublicEndpoint:       "https://public.example.com",
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "blade",
		AllowPrivateEndpoint: true,
	})
	require.NoError(t, err)

	key := "300004/20261210/1_doc.pdf"

	// 1. 206 Partial Content
	mode.Store(0)
	head, err := p.ReadObjectHead(ctx, key, 512)
	require.NoError(t, err)
	require.Equal(t, "bytes=0-511", lastRange)
	require.Equal(t, fullContent[:512], head)

	// 2. 服务端忽略 Range 返回 200 OK 时仍严格有界读取 512 字节
	mode.Store(1)
	head, err = p.ReadObjectHead(ctx, key, 512)
	require.NoError(t, err)
	require.Len(t, head, 512)
	require.Equal(t, fullContent[:512], head)

	// 3. 0 字节文件触发 416 Content-Range: bytes */0 返回空切片
	mode.Store(2)
	head, err = p.ReadObjectHead(ctx, key, 512)
	require.NoError(t, err)
	require.Empty(t, head)

	// 4. 404 Not Found 映射为 xerr.NotFound
	mode.Store(3)
	_, err = p.ReadObjectHead(ctx, key, 512)
	require.Error(t, err)
	ce, ok := err.(*xerr.CodeError)
	require.True(t, ok)
	require.Equal(t, xerr.NotFound, ce.Code)

	// 5. 跨租户拒绝
	otherCtx := tenant.WithTenant(t.Context(), "999999")
	_, err = p.ReadObjectHead(otherCtx, key, 512)
	require.Error(t, err)
}
