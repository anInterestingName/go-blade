// Package oss 提供多租户隔离的统一对象存储抽象层，基于标准 S3/MinIO 协议驱动实现。
package oss

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/xerr"
)

const (
	awsV4Algorithm   = "AWS4-HMAC-SHA256"
	awsV4Service     = "s3"
	awsV4RequestType = "aws4_request"
	unsignedPayload  = "UNSIGNED-PAYLOAD"
)

var (
	_ Provider         = (*S3Provider)(nil)
	_ ObjectStatter    = (*S3Provider)(nil)
	_ ObjectHeadReader = (*S3Provider)(nil)
	_ DirectPresigner  = (*S3Provider)(nil)
)

// S3Provider 实现基于标准 HTTP 与 AWS Signature Version 4 的 S3 / MinIO 存储驱动。
// 零第三方 SDK 依赖，100% 兼容 MinIO、AWS S3 及阿里云 OSS 等 S3 协议兼容存储。
type S3Provider struct {
	cfg             Config
	endpoint        *url.URL
	presignEndpoint *url.URL
	httpClient      *http.Client
	nowFunc         func() time.Time
}

// NewS3Provider 构造并返回一个 S3Provider 实例。
func NewS3Provider(cfg Config) (*S3Provider, error) {
	hasExplicitPublic := strings.TrimSpace(cfg.PublicEndpoint) != ""
	normalized := cfg.normalize()
	if normalized.Driver == "" {
		normalized.Driver = DriverS3
	}
	if normalized.Driver != DriverS3 && normalized.Driver != DriverMinIO {
		return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("不支持的对象存储驱动类型: %s", cfg.Driver))
	}
	if normalized.Endpoint == "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "S3/MinIO 存储驱动缺少 endpoint 配置")
	}
	parsedURL, err := url.Parse(normalized.Endpoint)
	if err != nil || parsedURL.Host == "" || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.User != nil || parsedURL.RawQuery != "" || parsedURL.Fragment != "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无效的 S3 endpoint 地址: %s", normalized.Endpoint))
	}
	presignURL := parsedURL
	if hasExplicitPublic {
		presignURL, err = ValidatePublicEndpoint(normalized.PublicEndpoint)
		if err != nil {
			return nil, err
		}
		normalized.PublicEndpoint = strings.TrimRight(presignURL.String(), "/")
	}
	normalized.AccessKey = strings.TrimSpace(normalized.AccessKey)
	if normalized.AccessKey == "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "S3/MinIO 存储驱动缺少 accessKey 配置")
	}
	normalized.SecretKey = strings.TrimSpace(normalized.SecretKey)
	if normalized.SecretKey == "" {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "S3/MinIO 存储驱动缺少 secretKey 配置")
	}

	remoteOpts := httputil.RemoteEndpointOptions{
		AllowPrivateEndpoint: normalized.AllowPrivateEndpoint,
		AllowedEndpointHosts: normalized.AllowedEndpointHosts,
	}
	validateCtx, cancelValidate := context.WithTimeout(context.Background(), 3*time.Second)
	err = httputil.ValidateRemoteEndpoint(validateCtx, normalized.Endpoint, remoteOpts)
	cancelValidate()
	if err != nil {
		return nil, err
	}

	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           httputil.SafeDialContext(remoteOpts),
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &S3Provider{
		cfg:             normalized,
		endpoint:        parsedURL,
		presignEndpoint: presignURL,
		httpClient: &http.Client{
			Timeout:   60 * time.Second,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errors.New("S3/MinIO 端点禁止 HTTP 重定向")
			},
		},
		nowFunc: func() time.Time {
			return time.Now().UTC()
		},
	}, nil
}

const s3InMemoryThreshold int64 = 512 * 1024

type s3UploadPayload struct {
	body        io.ReadCloser
	contentType string
	size        int64
	sha256Hex   string
	cleanup     func()
}

func (p *S3Provider) prepareS3UploadPayload(ctx context.Context, originalFilename string, reader io.Reader, declaredSize int64, contentType string) (*s3UploadPayload, error) {
	limit, err := validateUploadBounds(ctx, reader, declaredSize, p.cfg.MaxFileSize)
	if err != nil {
		return nil, err
	}

	chunkPtr := ossCopyBufPool.Get().(*[]byte)
	defer ossCopyBufPool.Put(chunkPtr)
	chunk := *chunkPtr

	var headBuf [512]byte
	var headLen int
	captureHead := func(b []byte) {
		if headLen >= len(headBuf) || len(b) == 0 {
			return
		}
		n := copy(headBuf[headLen:], b)
		headLen += n
	}

	// 优先对 io.ReadSeeker 走零整包堆分配流式哈希 + Seek 回放路径。
	if rs, ok := reader.(io.ReadSeeker); ok {
		if startPos, seekErr := rs.Seek(0, io.SeekCurrent); seekErr == nil {
			hasher := sha256.New()
			var actualSize int64
			limited := io.LimitReader(rs, limit+1)
			for {
				n, readErr := limited.Read(chunk)
				if n > 0 {
					actualSize += int64(n)
					if actualSize > limit {
						return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "文件大小超出限制（最大允许 %d 字节）", "The file exceeds the limit of %d bytes"), limit))
					}
					captureHead(chunk[:n])
					_, _ = hasher.Write(chunk[:n])
				}
				if readErr == io.EOF {
					break
				}
				if readErr != nil {
					return nil, readErr
				}
			}
			if _, err := rs.Seek(startPos, io.SeekStart); err != nil {
				return nil, err
			}
			var body io.ReadCloser = http.NoBody
			if actualSize > 0 {
				body = io.NopCloser(io.LimitReader(rs, actualSize))
			}
			return &s3UploadPayload{
				body:        body,
				contentType: resolveContentType(contentType, originalFilename, headBuf[:headLen]),
				size:        actualSize,
				sha256Hex:   hex.EncodeToString(hasher.Sum(nil)),
				cleanup:     func() {},
			}, nil
		}
	}

	// 非 Seekable 流：小文件（<= 512 KiB）直接内存缓冲，大文件落盘临时文件流式上传，彻底消除 20 MB 堆多倍拷贝。
	hasher := sha256.New()
	var smallBuf bytes.Buffer
	if declaredSize > 0 && declaredSize <= s3InMemoryThreshold {
		smallBuf.Grow(int(declaredSize))
	}
	var tmpFile *os.File
	cleanupTmp := func() {
		if tmpFile != nil {
			name := tmpFile.Name()
			_ = tmpFile.Close()
			_ = os.Remove(name)
		}
	}

	var actualSize int64
	limited := io.LimitReader(reader, limit+1)
	for {
		n, readErr := limited.Read(chunk)
		if n > 0 {
			actualSize += int64(n)
			if actualSize > limit {
				cleanupTmp()
				return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "文件大小超出限制（最大允许 %d 字节）", "The file exceeds the limit of %d bytes"), limit))
			}
			captureHead(chunk[:n])
			_, _ = hasher.Write(chunk[:n])

			if tmpFile == nil && actualSize <= s3InMemoryThreshold {
				smallBuf.Write(chunk[:n])
			} else {
				if tmpFile == nil {
					f, tmpErr := os.CreateTemp("", "blade-s3-upload-*")
					if tmpErr != nil {
						return nil, tmpErr
					}
					tmpFile = f
					if smallBuf.Len() > 0 {
						if _, wErr := tmpFile.Write(smallBuf.Bytes()); wErr != nil {
							cleanupTmp()
							return nil, wErr
						}
						smallBuf.Reset()
					}
				}
				if _, wErr := tmpFile.Write(chunk[:n]); wErr != nil {
					cleanupTmp()
					return nil, wErr
				}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			cleanupTmp()
			return nil, readErr
		}
	}

	resolvedCT := resolveContentType(contentType, originalFilename, headBuf[:headLen])
	payloadHash := hex.EncodeToString(hasher.Sum(nil))
	if tmpFile != nil {
		if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
			cleanupTmp()
			return nil, err
		}
		return &s3UploadPayload{
			body:        io.NopCloser(io.LimitReader(tmpFile, actualSize)),
			contentType: resolvedCT,
			size:        actualSize,
			sha256Hex:   payloadHash,
			cleanup:     cleanupTmp,
		}, nil
	}

	data := smallBuf.Bytes()
	var body io.ReadCloser = http.NoBody
	if len(data) > 0 {
		body = io.NopCloser(bytes.NewReader(data))
	}
	return &s3UploadPayload{
		body:        body,
		contentType: resolvedCT,
		size:        actualSize,
		sha256Hex:   payloadHash,
		cleanup:     func() {},
	}, nil
}

// PutObject 使用 AWS Signature Version 4 签名向 S3/MinIO 发起 PUT Object 请求。
func (p *S3Provider) PutObject(ctx context.Context, originalFilename string, reader io.Reader, size int64, contentType string) (*OssFile, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	objectKey, err := buildTenantObjectKeyWithExts(ctx, originalFilename, p.cfg.AllowedExts)
	if err != nil {
		return nil, err
	}

	prepared, err := p.prepareS3UploadPayload(ctx, originalFilename, reader, size, contentType)
	if err != nil {
		return nil, err
	}
	defer prepared.cleanup()

	req, targetURL, canonicalURI, err := p.newInternalRequest(ctx, http.MethodPut, objectKey, prepared.body)
	if err != nil {
		return nil, err
	}

	req.ContentLength = prepared.size
	req.Header.Set("Content-Type", prepared.contentType)
	p.signRequestV4Hash(req, canonicalURI, prepared.sha256Hex)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("s3 PutObject failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes)))
	}

	return &OssFile{
		Link:         targetURL,
		Domain:       p.cfg.Endpoint,
		Name:         objectKey,
		OriginalName: originalFilename,
		Size:         prepared.size,
		ContentType:  prepared.contentType,
	}, nil
}

// GetObject 使用 AWS Signature Version 4 签名向 S3/MinIO 发起 GET Object 请求并返回响应流。
func (p *S3Provider) GetObject(ctx context.Context, objectKey string) (io.ReadCloser, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return nil, err
	}

	req, _, canonicalURI, err := p.newInternalRequest(ctx, http.MethodGet, cleanedKey, nil)
	if err != nil {
		return nil, err
	}

	p.signRequestV4(req, canonicalURI, nil)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
		return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("s3 GetObject failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes)))
	}

	return resp.Body, nil
}

// StatObject 使用 AWS Signature Version 4 签名向 S3/MinIO 发起轻量 HEAD Object 请求探测对象存在性与大小。
func (p *S3Provider) StatObject(ctx context.Context, objectKey string) (*ObjectInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return nil, err
	}

	req, _, canonicalURI, err := p.newInternalRequest(ctx, http.MethodHead, cleanedKey, nil)
	if err != nil {
		return nil, err
	}

	p.signRequestV4(req, canonicalURI, nil)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound {
		return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("s3 StatObject failed with status %d", resp.StatusCode)
	}

	return &ObjectInfo{
		Size:        resp.ContentLength,
		ContentType: strings.TrimSpace(resp.Header.Get("Content-Type")),
		ETag:        normalizeETag(resp.Header.Get("ETag")),
	}, nil
}

// normalizeETag 清理 S3/MinIO 响应头中的 ETag（去除首尾空白与双引号）。
func normalizeETag(raw string) string {
	trimmed := strings.TrimSpace(raw)
	return strings.TrimSpace(strings.Trim(trimmed, `"`))
}

// ReadObjectHead 使用 Range 请求向内网 S3/MinIO 端点仅读取对象前 maxBytes 字节供魔数探测，兼容 200 与 206 响应。
func (p *S3Provider) ReadObjectHead(ctx context.Context, objectKey string, maxBytes int64) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return nil, err
	}
	if maxBytes <= 0 {
		maxBytes = defaultHeadReadBytes
	}

	req, _, canonicalURI, err := p.newInternalRequest(ctx, http.MethodGet, cleanedKey, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", maxBytes-1))
	p.signRequestV4(req, canonicalURI, nil)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound {
		return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
	}
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		if strings.HasSuffix(strings.TrimSpace(resp.Header.Get("Content-Range")), "/0") {
			return []byte{}, nil
		}
		return nil, fmt.Errorf("s3 ReadObjectHead failed with status %d", resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return nil, fmt.Errorf("s3 ReadObjectHead failed with status %d", resp.StatusCode)
	}

	head, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes))
	if err != nil {
		return nil, err
	}
	return head, nil
}

// DeleteObject 使用 AWS Signature Version 4 签名向 S3/MinIO 发起 DELETE Object 请求。
func (p *S3Provider) DeleteObject(ctx context.Context, objectKey string) error {
	if ctx == nil {
		ctx = context.Background()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return err
	}

	req, _, canonicalURI, err := p.newInternalRequest(ctx, http.MethodDelete, cleanedKey, nil)
	if err != nil {
		return err
	}

	p.signRequestV4(req, canonicalURI, nil)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("s3 DeleteObject failed with status %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes)))
	}
	return nil
}

// PresignedPutURL 生成多租户隔离的对象 Key 以及标准 S3 Query-String Presigned PUT URL（AWS4-HMAC-SHA256）。
func (p *S3Provider) PresignedPutURL(ctx context.Context, originalFilename string, expires time.Duration) (string, string, error) {
	objectKey, signedURL, _, err := p.PresignedPutURLWithOptions(ctx, originalFilename, expires, PresignPutOptions{})
	if err != nil {
		return "", "", err
	}
	return objectKey, signedURL, nil
}

// PresignedPutURLWithOptions 生成带强约束参数的客户端直传 PUT 预签名 URL，并返回客户端需携带的请求头集合。
func (p *S3Provider) PresignedPutURLWithOptions(ctx context.Context, originalFilename string, expires time.Duration, opts PresignPutOptions) (string, string, map[string]string, error) {
	if ctx != nil && ctx.Err() != nil {
		return "", "", nil, ctx.Err()
	}
	if opts.ContentLength < 0 {
		return "", "", nil, xerr.NewCodeError(xerr.RequestParamError, "文件大小不能为负数")
	}
	maxDirect := p.cfg.DirectMaxFileSize
	if maxDirect <= 0 {
		maxDirect = DefaultDirectMaxFileSize
	}
	if opts.ContentLength > maxDirect {
		return "", "", nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("直传文件大小超出限制（最大允许 %d 字节）", maxDirect))
	}

	objectKey, err := buildTenantObjectKeyWithExts(ctx, originalFilename, p.cfg.AllowedExts)
	if err != nil {
		return "", "", nil, err
	}

	signedHeaders := make(map[string]string)
	requiredHeaders := make(map[string]string)
	if opts.CreateOnly {
		signedHeaders["if-none-match"] = "*"
		requiredHeaders["if-none-match"] = "*"
	}
	if opts.ContentLength > 0 {
		lenStr := strconv.FormatInt(opts.ContentLength, 10)
		signedHeaders["content-length"] = lenStr
		requiredHeaders["content-length"] = lenStr
	}
	if ct := strings.TrimSpace(opts.ContentType); ct != "" {
		if strings.ContainsAny(ct, "\r\n\x00") {
			return "", "", nil, xerr.NewCodeError(xerr.RequestParamError, "Content-Type 包含非法字符")
		}
		signedHeaders["content-type"] = ct
		requiredHeaders["content-type"] = ct
	}

	signedURL, err := p.presignURLWithParams(presignParams{
		method:        http.MethodPut,
		objectKey:     objectKey,
		expires:       expires,
		signedHeaders: signedHeaders,
	})
	if err != nil {
		return "", "", nil, err
	}
	return objectKey, signedURL, requiredHeaders, nil
}

// PresignedGetURL 生成指定对象的标准 S3 Query-String Presigned GET URL（AWS4-HMAC-SHA256）。
func (p *S3Provider) PresignedGetURL(ctx context.Context, objectKey string, expires time.Duration) (string, error) {
	return p.PresignedGetURLWithOptions(ctx, objectKey, expires, PresignGetOptions{})
}

// PresignedGetURLWithOptions 生成支持 response-content-disposition 等响应头覆写的 S3 Query-String Presigned GET URL。
func (p *S3Provider) PresignedGetURLWithOptions(ctx context.Context, objectKey string, expires time.Duration, opts PresignGetOptions) (string, error) {
	if ctx != nil && ctx.Err() != nil {
		return "", ctx.Err()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return "", err
	}

	extraQuery := url.Values{}
	if disp := strings.TrimSpace(opts.ResponseContentDisposition); disp != "" {
		if strings.ContainsAny(disp, "\r\n\x00") {
			return "", xerr.NewCodeError(xerr.RequestParamError, "响应头参数包含非法字符")
		}
		extraQuery.Set("response-content-disposition", disp)
	}
	if ct := strings.TrimSpace(opts.ResponseContentType); ct != "" {
		if strings.ContainsAny(ct, "\r\n\x00") {
			return "", xerr.NewCodeError(xerr.RequestParamError, "响应头参数包含非法字符")
		}
		extraQuery.Set("response-content-type", ct)
	}

	return p.presignURLWithParams(presignParams{
		method:     http.MethodGet,
		objectKey:  cleanedKey,
		expires:    expires,
		extraQuery: extraQuery,
	})
}

func (p *S3Provider) newInternalRequest(ctx context.Context, method, objectKey string, body io.Reader) (*http.Request, string, string, error) {
	targetURL, canonicalURI, hostHeader := p.buildObjectURLFor(p.endpoint, objectKey)
	req, err := http.NewRequestWithContext(ctx, method, targetURL, body)
	if err != nil {
		return nil, "", "", err
	}
	req.Host = hostHeader
	req.Header.Set("Host", hostHeader)
	return req, targetURL, canonicalURI, nil
}

// buildObjectURL 使用内网端点构建 S3 对象完整 URL 与规范化 URI 路径。
func (p *S3Provider) buildObjectURL(objectKey string) (fullURL string, canonicalURI string) {
	fullURL, canonicalURI, _ = p.buildObjectURLFor(p.endpoint, objectKey)
	return fullURL, canonicalURI
}

// buildObjectURLFor 根据给定端点与路径风格（Path-Style 或 Virtual-Hosted-Style）构建目标 URL、CanonicalURI 与 Host 头。
func (p *S3Provider) buildObjectURLFor(base *url.URL, objectKey string) (fullURL string, canonicalURI string, hostHeader string) {
	basePath := strings.TrimRight(base.Path, "/")
	escapedKey := escapeObjectKeyPath(objectKey)
	if p.cfg.UsePathStyleEnabled() {
		hostHeader = base.Host
		canonicalURI = fmt.Sprintf("%s/%s/%s", basePath, s3URIEscape(p.cfg.BucketName, true), escapedKey)
	} else {
		hostHeader = fmt.Sprintf("%s.%s", p.cfg.BucketName, base.Host)
		canonicalURI = fmt.Sprintf("%s/%s", basePath, escapedKey)
	}
	if !strings.HasPrefix(canonicalURI, "/") {
		canonicalURI = "/" + canonicalURI
	}
	fullURL = fmt.Sprintf("%s://%s%s", base.Scheme, hostHeader, canonicalURI)
	return fullURL, canonicalURI, hostHeader
}

// signRequestV4 对标准 HTTP 请求注入 AWS Signature Version 4 请求头（Authorization, X-Amz-Date, X-Amz-Content-Sha256）。
func (p *S3Provider) signRequestV4(req *http.Request, canonicalURI string, payload []byte) {
	p.signRequestV4Hash(req, canonicalURI, sha256Hex(payload))
}

func (p *S3Provider) signRequestV4Hash(req *http.Request, canonicalURI string, payloadHash string) {
	now := p.nowFunc().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")

	host := strings.TrimSpace(req.Host)
	if host == "" {
		host = p.endpoint.Host
	}
	req.Host = host
	req.Header.Set("Host", host)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	headersToSign := map[string]string{
		"host":                 host,
		"x-amz-content-sha256": payloadHash,
		"x-amz-date":           amzDate,
	}
	if ct := strings.TrimSpace(req.Header.Get("Content-Type")); ct != "" {
		headersToSign["content-type"] = ct
	}
	if rng := strings.TrimSpace(req.Header.Get("Range")); rng != "" {
		headersToSign["range"] = rng
	}

	var signedHeaderNames []string
	for k := range headersToSign {
		signedHeaderNames = append(signedHeaderNames, k)
	}
	sort.Strings(signedHeaderNames)

	var canonicalHeaders strings.Builder
	for _, k := range signedHeaderNames {
		canonicalHeaders.WriteString(k)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(strings.TrimSpace(headersToSign[k]))
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(signedHeaderNames, ";")

	canonicalQuery := buildCanonicalQueryString(req.URL.Query())
	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, p.cfg.Region, awsV4Service, awsV4RequestType)
	stringToSign := strings.Join([]string{
		awsV4Algorithm,
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := deriveSigningKey(p.cfg.SecretKey, dateStamp, p.cfg.Region, awsV4Service)
	signature := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))

	authHeader := fmt.Sprintf(
		"%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		awsV4Algorithm,
		p.cfg.AccessKey,
		credentialScope,
		signedHeaders,
		signature,
	)
	req.Header.Set("Authorization", authHeader)
}

type presignParams struct {
	method        string
	objectKey     string
	expires       time.Duration
	signedHeaders map[string]string
	extraQuery    url.Values
}

// presignURL 生成符合 AWS Signature Version 4 规范的 Query-String 预签名 URL。
func (p *S3Provider) presignURL(method string, objectKey string, expires time.Duration) (string, error) {
	return p.presignURLWithParams(presignParams{
		method:    method,
		objectKey: objectKey,
		expires:   expires,
	})
}

func (p *S3Provider) presignURLWithParams(params presignParams) (string, error) {
	expires := params.expires
	if expires <= 0 {
		expires = DefaultPresignExpires
	}
	expSeconds := int64(expires.Seconds())
	if expSeconds <= 0 {
		expSeconds = 1
	}
	if expSeconds > MaxPresignExpiresSeconds {
		expSeconds = MaxPresignExpiresSeconds // S3 V4 预签名最长 7 天
	}

	now := p.nowFunc().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	credentialScope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, p.cfg.Region, awsV4Service, awsV4RequestType)

	presignBase := p.presignEndpoint
	if presignBase == nil {
		presignBase = p.endpoint
	}
	targetURL, canonicalURI, signHost := p.buildObjectURLFor(presignBase, params.objectKey)

	headersToSign := map[string]string{
		"host": signHost,
	}
	for k, v := range params.signedHeaders {
		lk := strings.ToLower(strings.TrimSpace(k))
		tv := strings.TrimSpace(v)
		if lk != "" && tv != "" {
			headersToSign[lk] = tv
		}
	}
	signedHeaderNames := make([]string, 0, len(headersToSign))
	for k := range headersToSign {
		signedHeaderNames = append(signedHeaderNames, k)
	}
	sort.Strings(signedHeaderNames)

	var canonicalHeaders strings.Builder
	for _, k := range signedHeaderNames {
		canonicalHeaders.WriteString(k)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(headersToSign[k])
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(signedHeaderNames, ";")

	query := url.Values{}
	for k, vs := range params.extraQuery {
		for _, v := range vs {
			query.Add(k, v)
		}
	}
	query.Set("X-Amz-Algorithm", awsV4Algorithm)
	query.Set("X-Amz-Credential", fmt.Sprintf("%s/%s", p.cfg.AccessKey, credentialScope))
	query.Set("X-Amz-Date", amzDate)
	query.Set("X-Amz-Expires", strconv.FormatInt(expSeconds, 10))
	query.Set("X-Amz-SignedHeaders", signedHeaders)

	canonicalQuery := buildCanonicalQueryString(query)
	canonicalRequest := strings.Join([]string{
		params.method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders.String(),
		signedHeaders,
		unsignedPayload,
	}, "\n")

	stringToSign := strings.Join([]string{
		awsV4Algorithm,
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := deriveSigningKey(p.cfg.SecretKey, dateStamp, p.cfg.Region, awsV4Service)
	signature := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))

	return fmt.Sprintf("%s?%s&X-Amz-Signature=%s", targetURL, canonicalQuery, signature), nil
}

// escapeObjectKeyPath 按 AWS S3 V4 URI 编码规范对 objectKey 的各路径段进行转义（保留 '/'）。
func escapeObjectKeyPath(objectKey string) string {
	return s3URIEscape(objectKey, false)
}

// s3URIEscape 严格遵循 AWS Signature V4 UriEncode 规范。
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

// buildCanonicalQueryString 构建按字节序排序的 AWS V4 规范化查询字符串。
func buildCanonicalQueryString(values url.Values) string {
	if len(values) == 0 {
		return ""
	}
	type kv struct {
		k string
		v string
	}
	var pairs []kv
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
	kSigning := hmacSHA256(kService, []byte(awsV4RequestType))
	return kSigning
}
