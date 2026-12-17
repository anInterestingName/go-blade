// Package osstest 提供面向单测与集成测试的线程安全内存 Mock S3 服务，零外部依赖即可真实校验生产 S3Provider 协议行为。
package osstest

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/oss"
)

const (
	// DefaultAccessKey 是 MockS3Server 默认注册的测试访问密钥 ID。
	DefaultAccessKey = "test-ak"
	// DefaultSecretKey 是 MockS3Server 默认注册的测试秘密访问密钥。
	DefaultSecretKey = "test-sk"
	// DefaultRegion 是 MockS3Server 默认配置使用的 S3 区域名称。
	DefaultRegion = oss.DefaultRegion
	// DefaultBucket 是 MockS3Server.Config 未指定桶名时使用的默认存储桶名称。
	DefaultBucket = oss.DefaultBucketName

	awsV4Algorithm   = "AWS4-HMAC-SHA256"
	awsV4Service     = "s3"
	awsV4RequestType = "aws4_request"
	unsignedPayload  = "UNSIGNED-PAYLOAD"
)

// Option 定义构造 MockS3Server 时的可选配置函数。
type Option func(*mockS3Options)

type mockS3Options struct {
	accessKey           string
	secretKey           string
	region              string
	enforceRegion       bool
	strictAuth          bool
	virtualHostSuffixes []string
}

// WithCredentials 自定义 MockS3Server 的默认访问凭据，并在服务启动时注册用于 AWS SigV4 完整验签。
func WithCredentials(accessKey, secretKey string) Option {
	return func(o *mockS3Options) {
		if ak := strings.TrimSpace(accessKey); ak != "" {
			o.accessKey = ak
		}
		if sk := strings.TrimSpace(secretKey); sk != "" {
			o.secretKey = sk
		}
	}
}

// WithRegion 设置 MockS3Server 的默认区域，并在验签时强制要求请求 Credential 中的 Region 与之一致。
func WithRegion(region string) Option {
	return func(o *mockS3Options) {
		if r := strings.TrimSpace(region); r != "" {
			o.region = r
			o.enforceRegion = true
		}
	}
}

// WithStrictAuth 控制是否拒绝未在凭据表中注册的 AccessKey。
// 默认 false：已注册 AccessKey 均执行完整 AWS SigV4 密码学验签；未注册 AccessKey 仍校验协议格式、过期时间与负载摘要。
func WithStrictAuth(strict bool) Option {
	return func(o *mockS3Options) {
		o.strictAuth = strict
	}
}

// WithVirtualHostSuffix 登记额外的 Virtual-Hosted-Style 基础域名后缀（如 "oss.example.com"），用于虚拟主机重写场景测试。
func WithVirtualHostSuffix(suffix string) Option {
	return func(o *mockS3Options) {
		s := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(suffix, ".")))
		if s != "" {
			o.virtualHostSuffixes = append(o.virtualHostSuffixes, s)
		}
	}
}

type mockObject struct {
	data         []byte
	contentType  string
	etag         string
	lastModified time.Time
}

// MockS3Server 封装基于 httptest.Server 的线程安全内存 S3/MinIO 测试服务端。
// 支持 Path-Style 与 Virtual-Hosted-Style 寻址、AWS SigV4 普通请求与预签名请求验签、
// PUT、GET（含 Range 206 / 416 与 response-content-* 覆盖）、HEAD（含标准双引号 ETag）与 DELETE。
type MockS3Server struct {
	server              *httptest.Server
	listenHost          string
	listenHostname      string
	defaultAccessKey    string
	defaultSecretKey    string
	defaultRegion       string
	enforceRegion       bool
	strictAuth          bool
	virtualHostSuffixes []string

	mu           sync.RWMutex
	objects      map[string]mockObject
	credentials  map[string]string
	nowFunc      func() time.Time
	beforeHandle func(w http.ResponseWriter, r *http.Request) bool

	putCount      atomic.Int64
	getCount      atomic.Int64
	fullGetCount  atomic.Int64
	rangeGetCount atomic.Int64
	headCount     atomic.Int64
	deleteCount   atomic.Int64
}

// NewMockS3Server 创建并启动一个本地回环内存 Mock S3 服务实例，调用方应在测试结束时调用 Close 释放资源。
func NewMockS3Server(opts ...Option) *MockS3Server {
	cfg := mockS3Options{
		accessKey: DefaultAccessKey,
		secretKey: DefaultSecretKey,
		region:    DefaultRegion,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	s := &MockS3Server{
		defaultAccessKey:    cfg.accessKey,
		defaultSecretKey:    cfg.secretKey,
		defaultRegion:       cfg.region,
		enforceRegion:       cfg.enforceRegion,
		strictAuth:          cfg.strictAuth,
		virtualHostSuffixes: cfg.virtualHostSuffixes,
		objects:             make(map[string]mockObject),
		credentials: map[string]string{
			cfg.accessKey: cfg.secretKey,
		},
		nowFunc: func() time.Time {
			return time.Now().UTC()
		},
	}

	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	if parsed, err := url.Parse(s.server.URL); err == nil {
		s.listenHost = strings.ToLower(parsed.Host)
		s.listenHostname = strings.ToLower(parsed.Hostname())
	}
	return s
}

// URL 返回 MockS3Server 的本地 HTTP 根地址（如 "http://127.0.0.1:xxxxx"）。
func (s *MockS3Server) URL() string {
	if s == nil || s.server == nil {
		return ""
	}
	return s.server.URL
}

// Close 关闭底层 httptest.Server 并释放监听端口。
func (s *MockS3Server) Close() {
	if s != nil && s.server != nil {
		s.server.Close()
	}
}

// Config 生成指向当前 MockS3Server 的标准 MinIO/S3 配置，可直接传入 oss.NewProvider 或 oss.NewS3Provider。
func (s *MockS3Server) Config(bucket string) oss.Config {
	b := strings.TrimSpace(bucket)
	if b == "" {
		b = DefaultBucket
	}
	return oss.Config{
		Driver:               oss.DriverMinIO,
		Endpoint:             s.URL(),
		AccessKey:            s.defaultAccessKey,
		SecretKey:            s.defaultSecretKey,
		BucketName:           b,
		Region:               s.defaultRegion,
		AllowPrivateEndpoint: true,
	}
}

// Provider 构造并返回一个直连当前 MockS3Server 的生产 *oss.S3Provider 实例。
func (s *MockS3Server) Provider(bucket string) (*oss.S3Provider, error) {
	return oss.NewS3Provider(s.Config(bucket))
}

// AddCredentials 注册额外的 AccessKey 与 SecretKey，便于多租户测试启用完整 AWS SigV4 验签。
func (s *MockS3Server) AddCredentials(accessKey, secretKey string) {
	ak := strings.TrimSpace(accessKey)
	sk := strings.TrimSpace(secretKey)
	if ak == "" || sk == "" {
		return
	}
	s.mu.Lock()
	s.credentials[ak] = sk
	s.mu.Unlock()
}

// SetNowFunc 注入自定义时钟函数（传入 nil 恢复系统 UTC 时钟），用于可控测试预签名链接过期逻辑。
func (s *MockS3Server) SetNowFunc(fn func() time.Time) {
	s.mu.Lock()
	if fn == nil {
		s.nowFunc = func() time.Time { return time.Now().UTC() }
	} else {
		s.nowFunc = fn
	}
	s.mu.Unlock()
}

// SetBeforeHandle 设置请求前置拦截钩子；若钩子返回 true 表示已自行写回响应并跳过默认 S3 处理逻辑。
func (s *MockS3Server) SetBeforeHandle(fn func(w http.ResponseWriter, r *http.Request) bool) {
	s.mu.Lock()
	s.beforeHandle = fn
	s.mu.Unlock()
}

// PutCount 返回已处理的 HTTP PUT 请求总次数。
func (s *MockS3Server) PutCount() int64 {
	return s.putCount.Load()
}

// GetCount 返回已处理的 HTTP GET 请求总次数（等于 FullGetCount 与 RangeGetCount 之和）。
func (s *MockS3Server) GetCount() int64 {
	return s.getCount.Load()
}

// FullGetCount 返回未携带 Range 请求头的全量 HTTP GET 次数。
func (s *MockS3Server) FullGetCount() int64 {
	return s.fullGetCount.Load()
}

// RangeGetCount 返回携带 Range 请求头的局部 HTTP GET 次数。
func (s *MockS3Server) RangeGetCount() int64 {
	return s.rangeGetCount.Load()
}

// HeadCount 返回已处理的 HTTP HEAD 请求总次数。
func (s *MockS3Server) HeadCount() int64 {
	return s.headCount.Load()
}

// DeleteCount 返回已处理的 HTTP DELETE 请求总次数。
func (s *MockS3Server) DeleteCount() int64 {
	return s.deleteCount.Load()
}

// ResetCounts 将所有 HTTP 请求计数器归零。
func (s *MockS3Server) ResetCounts() {
	s.putCount.Store(0)
	s.getCount.Store(0)
	s.fullGetCount.Store(0)
	s.rangeGetCount.Store(0)
	s.headCount.Store(0)
	s.deleteCount.Store(0)
}

// PutObjectDirect 绕过 HTTP 与请求计数直接向内存对象表写入对象，并返回标准带双引号的 ETag 字符串。
func (s *MockS3Server) PutObjectDirect(bucket, key string, data []byte, contentType string) string {
	sk := formatStorageKey(bucket, key)
	ct := strings.TrimSpace(contentType)
	if ct == "" {
		ct = "application/octet-stream"
	}
	cloned := bytes.Clone(data)
	if cloned == nil {
		cloned = []byte{}
	}
	etag := formatQuotedETag(cloned)

	s.mu.Lock()
	s.objects[sk] = mockObject{
		data:         cloned,
		contentType:  ct,
		etag:         etag,
		lastModified: s.nowLocked(),
	}
	s.mu.Unlock()
	return etag
}

// GetObjectDirect 绕过 HTTP 与请求计数直接读取内存对象副本、Content-Type 与标准双引号 ETag。
func (s *MockS3Server) GetObjectDirect(bucket, key string) (data []byte, contentType string, etag string, ok bool) {
	sk := formatStorageKey(bucket, key)
	s.mu.RLock()
	obj, exists := s.objects[sk]
	s.mu.RUnlock()
	if !exists {
		return nil, "", "", false
	}
	return bytes.Clone(obj.data), obj.contentType, obj.etag, true
}

// DeleteObjectDirect 绕过 HTTP 与请求计数直接从内存对象表移除对象，便于测试并发删除与 TOCTOU 防护。
func (s *MockS3Server) DeleteObjectDirect(bucket, key string) {
	sk := formatStorageKey(bucket, key)
	s.mu.Lock()
	delete(s.objects, sk)
	s.mu.Unlock()
}

// HasObject 判断指定桶与对象键在内存对象表中是否存在。
func (s *MockS3Server) HasObject(bucket, key string) bool {
	sk := formatStorageKey(bucket, key)
	s.mu.RLock()
	_, exists := s.objects[sk]
	s.mu.RUnlock()
	return exists
}

// ObjectCount 返回当前内存对象表中的对象总数。
func (s *MockS3Server) ObjectCount() int {
	s.mu.RLock()
	n := len(s.objects)
	s.mu.RUnlock()
	return n
}

func (s *MockS3Server) now() time.Time {
	s.mu.RLock()
	fn := s.nowFunc
	s.mu.RUnlock()
	if fn == nil {
		return time.Now().UTC()
	}
	return fn().UTC()
}

func (s *MockS3Server) nowLocked() time.Time {
	if s.nowFunc == nil {
		return time.Now().UTC()
	}
	return s.nowFunc().UTC()
}

func (s *MockS3Server) lookupSecret(accessKey string) (string, bool) {
	s.mu.RLock()
	sk, ok := s.credentials[accessKey]
	s.mu.RUnlock()
	return sk, ok
}

func (s *MockS3Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	hook := s.beforeHandle
	s.mu.RUnlock()
	if hook != nil && hook(w, r) {
		return
	}

	bucket, key, ok := s.extractBucketAndKey(r)
	if !ok {
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "missing bucket or object key")
		return
	}

	var putBody []byte
	if r.Method == http.MethodPut {
		var err error
		putBody, err = io.ReadAll(r.Body)
		if err != nil {
			writeS3Error(w, http.StatusInternalServerError, "InternalError", "failed to read request body")
			return
		}
	}

	if statusCode, errCode, errMsg := s.verifyAuth(r, putBody); statusCode != 0 {
		writeS3Error(w, statusCode, errCode, errMsg)
		return
	}

	sk := formatStorageKey(bucket, key)

	switch r.Method {
	case http.MethodPut:
		s.handlePut(w, r, sk, putBody)
	case http.MethodHead:
		s.handleHead(w, sk)
	case http.MethodGet:
		s.handleGet(w, r, sk)
	case http.MethodDelete:
		s.handleDelete(w, sk)
	default:
		writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "unsupported http method")
	}
}

func (s *MockS3Server) handlePut(w http.ResponseWriter, r *http.Request, sk string, body []byte) {
	s.putCount.Add(1)
	if body == nil {
		body = []byte{}
	}
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	if ct == "" {
		ct = "application/octet-stream"
	}
	etag := formatQuotedETag(body)

	s.mu.Lock()
	if _, exists := s.objects[sk]; exists && r.Header.Get("If-None-Match") == "*" {
		s.mu.Unlock()
		writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "object already exists")
		return
	}
	s.objects[sk] = mockObject{
		data:         bytes.Clone(body),
		contentType:  ct,
		etag:         etag,
		lastModified: s.nowLocked(),
	}
	s.mu.Unlock()

	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
}

func (s *MockS3Server) handleHead(w http.ResponseWriter, sk string) {
	s.headCount.Add(1)
	s.mu.RLock()
	obj, exists := s.objects[sk]
	s.mu.RUnlock()
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", obj.contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
	w.Header().Set("ETag", obj.etag)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Last-Modified", obj.lastModified.UTC().Format(http.TimeFormat))
	w.WriteHeader(http.StatusOK)
}

func (s *MockS3Server) handleGet(w http.ResponseWriter, r *http.Request, sk string) {
	s.getCount.Add(1)
	rangeHeader := strings.TrimSpace(r.Header.Get("Range"))
	if rangeHeader != "" {
		s.rangeGetCount.Add(1)
	} else {
		s.fullGetCount.Add(1)
	}

	s.mu.RLock()
	obj, exists := s.objects[sk]
	s.mu.RUnlock()
	if !exists {
		writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
		return
	}

	q := r.URL.Query()
	ct := obj.contentType
	if overrideCT := strings.TrimSpace(q.Get("response-content-type")); overrideCT != "" {
		ct = overrideCT
	}
	if overrideDisp := strings.TrimSpace(q.Get("response-content-disposition")); overrideDisp != "" {
		w.Header().Set("Content-Disposition", overrideDisp)
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("ETag", obj.etag)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Last-Modified", obj.lastModified.UTC().Format(http.TimeFormat))

	if rangeHeader == "" {
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)
		return
	}

	total := int64(len(obj.data))
	start, end, ok := parseByteRange(rangeHeader, total)
	if !ok {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}

	part := obj.data[start : end+1]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
	w.Header().Set("Content-Length", strconv.Itoa(len(part)))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(part)
}

func (s *MockS3Server) handleDelete(w http.ResponseWriter, sk string) {
	s.deleteCount.Add(1)
	s.mu.Lock()
	delete(s.objects, sk)
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *MockS3Server) extractBucketAndKey(r *http.Request) (string, string, bool) {
	reqHost := strings.ToLower(strings.TrimSpace(r.Host))
	reqHostname := extractHostname(reqHost)

	if bucket, ok := s.extractVirtualHostBucket(reqHost, reqHostname); ok {
		key := strings.TrimPrefix(r.URL.Path, "/")
		if bucket == "" || strings.Contains(bucket, "/") || key == "" {
			return "", "", false
		}
		return bucket, key, true
	}

	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, found := strings.Cut(trimmed, "/")
	if !found || bucket == "" || key == "" {
		return "", "", false
	}
	return bucket, key, true
}

func (s *MockS3Server) extractVirtualHostBucket(reqHost, reqHostname string) (string, bool) {
	if s.listenHost != "" && strings.HasSuffix(reqHost, "."+s.listenHost) {
		return strings.TrimSuffix(reqHost, "."+s.listenHost), true
	}
	if s.listenHostname != "" && strings.HasSuffix(reqHostname, "."+s.listenHostname) {
		return strings.TrimSuffix(reqHostname, "."+s.listenHostname), true
	}
	if strings.HasSuffix(reqHostname, ".localhost") {
		return strings.TrimSuffix(reqHostname, ".localhost"), true
	}
	for _, suffix := range s.virtualHostSuffixes {
		if strings.HasSuffix(reqHostname, "."+suffix) {
			return strings.TrimSuffix(reqHostname, "."+suffix), true
		}
	}
	return "", false
}

func (s *MockS3Server) verifyAuth(r *http.Request, body []byte) (int, string, string) {
	q := r.URL.Query()
	if q.Get("X-Amz-Algorithm") != "" {
		return s.verifyPresignedQuery(r, q, body)
	}
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); auth != "" {
		return s.verifyHeaderAuth(r, auth, body)
	}
	return http.StatusForbidden, "AccessDenied", "missing AWS Signature Version 4 credentials"
}

func (s *MockS3Server) verifyHeaderAuth(r *http.Request, authHeader string, body []byte) (int, string, string) {
	if !strings.HasPrefix(authHeader, awsV4Algorithm+" ") {
		return http.StatusForbidden, "InvalidRequest", "unsupported authorization algorithm"
	}

	params := parseAuthParams(strings.TrimPrefix(authHeader, awsV4Algorithm+" "))
	credParts := strings.Split(params["Credential"], "/")
	signedHeadersStr := params["SignedHeaders"]
	providedSig := params["Signature"]
	amzDate := strings.TrimSpace(r.Header.Get("X-Amz-Date"))
	contentSha := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))

	if len(credParts) != 5 || signedHeadersStr == "" || !isHex64(providedSig) || amzDate == "" || contentSha == "" {
		return http.StatusForbidden, "AuthorizationHeaderMalformed", "malformed AWS4 authorization header"
	}
	accessKey, dateStamp, region, service, reqType := credParts[0], credParts[1], credParts[2], credParts[3], credParts[4]
	if accessKey == "" || service != awsV4Service || reqType != awsV4RequestType {
		return http.StatusForbidden, "AuthorizationHeaderMalformed", "invalid AWS4 credential scope"
	}
	if _, err := time.Parse("20060102T150405Z", amzDate); err != nil || !strings.HasPrefix(amzDate, dateStamp) {
		return http.StatusForbidden, "AuthorizationHeaderMalformed", "invalid X-Amz-Date header"
	}
	if s.enforceRegion && region != s.defaultRegion {
		return http.StatusForbidden, "AuthorizationHeaderMalformed", "credential region mismatch"
	}

	if r.Method == http.MethodPut && contentSha != unsignedPayload {
		if sha256Hex(body) != contentSha {
			return http.StatusBadRequest, "XAmzContentSHA256Mismatch", "the provided x-amz-content-sha256 does not match payload"
		}
	}

	secretKey, known := s.lookupSecret(accessKey)
	if !known {
		if s.strictAuth {
			return http.StatusForbidden, "InvalidAccessKeyId", "unknown access key"
		}
		return 0, "", ""
	}

	canonicalQuery := buildCanonicalQueryString(r.URL.Query())
	expectedSig := computeSigV4(r, body, signedHeadersStr, canonicalQuery, contentSha, amzDate, dateStamp, region, secretKey)
	if !hmac.Equal([]byte(expectedSig), []byte(providedSig)) {
		return http.StatusForbidden, "SignatureDoesNotMatch", "request signature does not match"
	}
	return 0, "", ""
}

func (s *MockS3Server) verifyPresignedQuery(r *http.Request, q url.Values, body []byte) (int, string, string) {
	if q.Get("X-Amz-Algorithm") != awsV4Algorithm {
		return http.StatusForbidden, "AuthorizationQueryParametersError", "unsupported presigned algorithm"
	}

	credParts := strings.Split(q.Get("X-Amz-Credential"), "/")
	amzDate := strings.TrimSpace(q.Get("X-Amz-Date"))
	expiresRaw := strings.TrimSpace(q.Get("X-Amz-Expires"))
	signedHeadersStr := strings.TrimSpace(q.Get("X-Amz-SignedHeaders"))
	providedSig := strings.TrimSpace(q.Get("X-Amz-Signature"))

	if len(credParts) != 5 || amzDate == "" || expiresRaw == "" || signedHeadersStr == "" || !isHex64(providedSig) {
		return http.StatusForbidden, "AuthorizationQueryParametersError", "malformed presigned query parameters"
	}
	accessKey, dateStamp, region, service, reqType := credParts[0], credParts[1], credParts[2], credParts[3], credParts[4]
	if accessKey == "" || service != awsV4Service || reqType != awsV4RequestType {
		return http.StatusForbidden, "AuthorizationQueryParametersError", "invalid presigned credential scope"
	}

	signedAt, err := time.Parse("20060102T150405Z", amzDate)
	if err != nil || !strings.HasPrefix(amzDate, dateStamp) {
		return http.StatusForbidden, "AuthorizationQueryParametersError", "invalid X-Amz-Date parameter"
	}
	expSec, err := strconv.ParseInt(expiresRaw, 10, 64)
	if err != nil || expSec <= 0 || expSec > oss.MaxPresignExpiresSeconds {
		return http.StatusForbidden, "AuthorizationQueryParametersError", "invalid X-Amz-Expires parameter"
	}
	if s.now().After(signedAt.Add(time.Duration(expSec) * time.Second)) {
		return http.StatusForbidden, "AccessDenied", "Request has expired"
	}
	if s.enforceRegion && region != s.defaultRegion {
		return http.StatusForbidden, "AuthorizationQueryParametersError", "credential region mismatch"
	}

	secretKey, known := s.lookupSecret(accessKey)
	if !known {
		if s.strictAuth {
			return http.StatusForbidden, "InvalidAccessKeyId", "unknown access key"
		}
		return 0, "", ""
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
	expectedSig := computeSigV4(r, body, signedHeadersStr, canonicalQuery, unsignedPayload, amzDate, dateStamp, region, secretKey)
	if !hmac.Equal([]byte(expectedSig), []byte(providedSig)) {
		return http.StatusForbidden, "SignatureDoesNotMatch", "presigned signature does not match"
	}
	return 0, "", ""
}

func computeSigV4(r *http.Request, body []byte, signedHeadersStr, canonicalQuery, payloadHash, amzDate, dateStamp, region, secretKey string) string {
	signedHeaders := strings.Split(signedHeadersStr, ";")
	var canonicalHeaders strings.Builder
	for _, h := range signedHeaders {
		lk := strings.ToLower(strings.TrimSpace(h))
		var val string
		switch lk {
		case "host":
			val = strings.TrimSpace(r.Host)
		case "content-length":
			if r.ContentLength >= 0 {
				val = strconv.FormatInt(r.ContentLength, 10)
			} else if hdrLen := strings.TrimSpace(r.Header.Get("Content-Length")); hdrLen != "" {
				val = hdrLen
			}
		default:
			vals := r.Header.Values(lk)
			trimmed := make([]string, 0, len(vals))
			for _, v := range vals {
				trimmed = append(trimmed, strings.TrimSpace(v))
			}
			val = strings.Join(trimmed, ",")
		}
		canonicalHeaders.WriteString(lk)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(val)
		canonicalHeaders.WriteByte('\n')
	}

	canonicalURI := s3URIEscape(r.URL.Path, false)
	if canonicalURI == "" {
		canonicalURI = "/"
	}

	canonicalRequest := strings.Join([]string{
		r.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders.String(),
		signedHeadersStr,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, awsV4Service, awsV4RequestType)
	stringToSign := strings.Join([]string{
		awsV4Algorithm,
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := deriveSigningKey(secretKey, dateStamp, region, awsV4Service)
	return hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))
}

func parseAuthParams(raw string) map[string]string {
	out := make(map[string]string, 3)
	for _, part := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if ok {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

func parseByteRange(header string, total int64) (int64, int64, bool) {
	if total <= 0 {
		return 0, 0, false
	}
	if !strings.HasPrefix(strings.ToLower(header), "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(header[len("bytes="):])
	if spec == "" || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	startStr, endStr, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false
	}
	startStr = strings.TrimSpace(startStr)
	endStr = strings.TrimSpace(endStr)

	// 后缀范围：bytes=-<suffix>
	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= total {
			return 0, total - 1, true
		}
		return total - suffix, total - 1, true
	}

	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 || start >= total {
		return 0, 0, false
	}
	if endStr == "" {
		return start, total - 1, true
	}
	end, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < start {
		return 0, 0, false
	}
	if end >= total {
		end = total - 1
	}
	return start, end, true
}

func extractHostname(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return strings.ToLower(h)
	}
	return strings.ToLower(strings.Trim(hostport, "[]"))
}

func formatStorageKey(bucket, key string) string {
	return strings.Trim(strings.TrimSpace(bucket), "/") + "/" + strings.TrimPrefix(strings.TrimSpace(key), "/")
}

func formatQuotedETag(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func writeS3Error(w http.ResponseWriter, statusCode int, code, message string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(statusCode)
	_, _ = io.WriteString(w, fmt.Sprintf("<Error><Code>%s</Code><Message>%s</Message></Error>", code, message))
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func s3URIEscape(input string, encodeSlash bool) string {
	var sb strings.Builder
	for i := 0; i < len(input); i++ {
		ch := input[i]
		if (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') ||
			ch == '_' || ch == '-' || ch == '~' || ch == '.' {
			sb.WriteByte(ch)
		} else if ch == '/' && !encodeSlash {
			sb.WriteByte('/')
		} else {
			sb.WriteString(fmt.Sprintf("%%%02X", ch))
		}
	}
	return sb.String()
}

func buildCanonicalQueryString(values url.Values) string {
	if len(values) == 0 {
		return ""
	}
	type kv struct {
		k string
		v string
	}
	pairs := make([]kv, 0, len(values))
	for k, vs := range values {
		escapedKey := s3URIEscape(k, true)
		if len(vs) == 0 {
			pairs = append(pairs, kv{k: escapedKey, v: ""})
			continue
		}
		for _, v := range vs {
			pairs = append(pairs, kv{k: escapedKey, v: s3URIEscape(v, true)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k == pairs[j].k {
			return pairs[i].v < pairs[j].v
		}
		return pairs[i].k < pairs[j].k
	})

	parts := make([]string, 0, len(pairs))
	for _, p := range pairs {
		parts = append(parts, p.k+"="+p.v)
	}
	return strings.Join(parts, "&")
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(data)
	return mac.Sum(nil)
}

func deriveSigningKey(secretKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte(awsV4RequestType))
}
