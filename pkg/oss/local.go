// Package oss 提供多租户隔离的统一对象存储抽象层，支持本地/内存存储驱动与标准 S3/MinIO 协议驱动。
package oss

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/xerr"
)

type memoryObject struct {
	data        []byte
	contentType string
}

// LocalProvider 实现基于本地文件系统或纯内存的对象存储驱动。
// 当 Config.Driver == "memory" 或 Config.BaseDir 为空时默认使用内存存储；
// 当配置了有效的 BaseDir 且 Driver != "memory" 时将对象持久化至本地目录。
type LocalProvider struct {
	cfg     Config
	mu      sync.RWMutex
	objects map[string]memoryObject
}

var (
	_ Provider         = (*LocalProvider)(nil)
	_ ObjectStatter    = (*LocalProvider)(nil)
	_ ObjectHeadReader = (*LocalProvider)(nil)
)

// NewLocalProvider 构造并返回一个 LocalProvider 实例。
func NewLocalProvider(cfg Config) (*LocalProvider, error) {
	hasExplicitPublic := strings.TrimSpace(cfg.PublicEndpoint) != ""
	normalized := cfg.normalize()
	if hasExplicitPublic {
		parsedPublic, err := ValidatePublicEndpoint(normalized.PublicEndpoint)
		if err != nil {
			return nil, err
		}
		normalized.PublicEndpoint = strings.TrimRight(parsedPublic.String(), "/")
	}
	if normalized.Endpoint == "" {
		normalized.Endpoint = "http://127.0.0.1:8000"
	}
	if normalized.PublicEndpoint == "" {
		normalized.PublicEndpoint = normalized.Endpoint
	}
	if normalized.SecretKey == "" {
		key := make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, fmt.Errorf("生成本地资源签名密钥失败: %w", err)
		}
		normalized.SecretKey = hex.EncodeToString(key)
	}
	if normalized.AccessKey == "" {
		normalized.AccessKey = "blade-local"
	}

	if normalized.Driver == DriverLocal {
		if normalized.RequireLocalRoot || strings.TrimSpace(normalized.AllowedLocalRoot) != "" {
			resolvedBase, err := ValidateLocalBaseDir(normalized.AllowedLocalRoot, normalized.BaseDir)
			if err != nil {
				return nil, err
			}
			normalized.BaseDir = resolvedBase
		}
		if strings.TrimSpace(normalized.BaseDir) != "" {
			if err := os.MkdirAll(normalized.BaseDir, 0o755); err != nil {
				return nil, fmt.Errorf("failed to create local oss base directory: %w", err)
			}
		}
	}

	return &LocalProvider{
		cfg:     normalized,
		objects: make(map[string]memoryObject),
	}, nil
}

// useFilesystem 判断当前 LocalProvider 是否启用本地磁盘存储。
func (p *LocalProvider) useFilesystem() bool {
	return p.cfg.Driver != DriverMemory && strings.TrimSpace(p.cfg.BaseDir) != ""
}

// ValidateLocalBaseDir 校验动态本地存储目录必须严格位于服务端根目录的子目录内。
// 对根目录与目标目录解析绝对路径与已有祖先路径符号链接后，拒绝绝对路径逃逸、.. 穿越与符号链接逃逸。
func ValidateLocalBaseDir(rootDir, targetDir string) (string, error) {
	rootTrimmed := strings.TrimSpace(rootDir)
	if rootTrimmed == "" {
		return "", xerr.NewCodeError(xerr.RequestParamError, "服务端未配置本地存储根目录，禁止使用动态 local 存储")
	}
	targetTrimmed := strings.TrimSpace(targetDir)
	if targetTrimmed == "" {
		return "", xerr.NewCodeError(xerr.RequestParamError, "本地存储目录不能为空")
	}
	rootResolved, err := resolveExistingAncestorSymlinks(rootTrimmed)
	if err != nil {
		return "", xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("本地存储根目录无效: %v", err))
	}
	targetResolved, err := resolveExistingAncestorSymlinks(targetTrimmed)
	if err != nil {
		return "", xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("本地存储目录路径无效: %v", err))
	}
	rel, err := filepath.Rel(rootResolved, targetResolved)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", xerr.NewCodeError(xerr.RequestParamError, "本地存储目录必须位于服务端允许的根目录子目录内")
	}
	return targetResolved, nil
}

func resolveExistingAncestorSymlinks(rawPath string) (string, error) {
	absPath, err := filepath.Abs(rawPath)
	if err != nil {
		return "", err
	}
	cur := absPath
	var tail []string
	for {
		_, statErr := os.Lstat(cur)
		if statErr == nil {
			resolved, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", evalErr
			}
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return resolved, nil
		}
		if !os.IsNotExist(statErr) {
			return "", statErr
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return absPath, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

// resolveLocalFilePath 将对象 Key 解析为安全的本地文件系统路径，严格防御目录穿越与符号链接逃逸。
func (p *LocalProvider) resolveLocalFilePath(objectKey string) (string, error) {
	cleanedKey, err := cleanObjectKey(objectKey)
	if err != nil {
		return "", err
	}
	baseResolved, err := resolveExistingAncestorSymlinks(p.cfg.BaseDir)
	if err != nil {
		return "", err
	}
	targetResolved, err := resolveExistingAncestorSymlinks(filepath.Join(baseResolved, filepath.FromSlash(cleanedKey)))
	if err != nil {
		return "", xerr.NewCodeError(xerr.RequestParamError, "非法的本地存储对象路径")
	}
	rel, err := filepath.Rel(baseResolved, targetResolved)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", xerr.NewCodeError(xerr.RequestParamError, "非法的本地存储对象路径")
	}
	return targetResolved, nil
}

// PutObject 将文件流保存至内存或本地磁盘，并返回标准 OssFile 结构。
func (p *LocalProvider) PutObject(ctx context.Context, originalFilename string, reader io.Reader, size int64, contentType string) (*OssFile, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	objectKey, err := buildTenantObjectKeyWithExts(ctx, originalFilename, p.cfg.AllowedExts)
	if err != nil {
		return nil, err
	}

	var actualSize int64
	var resolvedCT string
	if p.useFilesystem() {
		limit, err := validateUploadBounds(ctx, reader, size, p.cfg.MaxFileSize)
		if err != nil {
			return nil, err
		}
		fullPath, err := p.resolveLocalFilePath(objectKey)
		if err != nil {
			return nil, err
		}
		if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
			return nil, err
		}
		tmpFile, err := os.CreateTemp(filepath.Dir(fullPath), ".upload-*")
		if err != nil {
			return nil, err
		}
		tmpPath := tmpFile.Name()
		committed := false
		defer func() {
			_ = tmpFile.Close()
			if !committed {
				_ = os.Remove(tmpPath)
			}
		}()

		chunkPtr := ossCopyBufPool.Get().(*[]byte)
		defer ossCopyBufPool.Put(chunkPtr)
		chunk := *chunkPtr

		var headBuf [512]byte
		var headLen int
		limited := io.LimitReader(reader, limit+1)
		for {
			n, readErr := limited.Read(chunk)
			if n > 0 {
				actualSize += int64(n)
				if actualSize > limit {
					return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "文件大小超出限制（最大允许 %d 字节）", "The file exceeds the limit of %d bytes"), limit))
				}
				if headLen < len(headBuf) {
					headLen += copy(headBuf[headLen:], chunk[:n])
				}
				if _, wErr := tmpFile.Write(chunk[:n]); wErr != nil {
					return nil, wErr
				}
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				return nil, readErr
			}
		}
		if err := tmpFile.Chmod(0o644); err != nil {
			return nil, err
		}
		if err := tmpFile.Close(); err != nil {
			return nil, err
		}
		if err := os.Rename(tmpPath, fullPath); err != nil {
			return nil, err
		}
		committed = true
		resolvedCT = resolveContentType(contentType, originalFilename, headBuf[:headLen])
	} else {
		data, err := readBounded(ctx, reader, size, p.cfg.MaxFileSize)
		if err != nil {
			return nil, err
		}
		actualSize = int64(len(data))
		resolvedCT = resolveContentType(contentType, originalFilename, data)
		p.mu.Lock()
		p.objects[objectKey] = memoryObject{
			data:        data,
			contentType: resolvedCT,
		}
		p.mu.Unlock()
	}

	link := fmt.Sprintf("%s/%s/%s", p.cfg.Endpoint, p.cfg.BucketName, objectKey)
	return &OssFile{
		Link:         link,
		Domain:       p.cfg.Endpoint,
		Name:         objectKey,
		OriginalName: originalFilename,
		Size:         actualSize,
		ContentType:  resolvedCT,
	}, nil
}

// GetObject 从内存或本地磁盘读取指定 objectKey 的数据流。
func (p *LocalProvider) GetObject(ctx context.Context, objectKey string) (io.ReadCloser, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return nil, err
	}

	if p.useFilesystem() {
		fullPath, err := p.resolveLocalFilePath(cleanedKey)
		if err != nil {
			return nil, err
		}
		f, err := os.Open(fullPath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
			}
			return nil, err
		}
		return f, nil
	}

	p.mu.RLock()
	obj, exists := p.objects[cleanedKey]
	p.mu.RUnlock()
	if !exists {
		return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
	}
	// obj.data 写入后保持只读不可变，直接返回 bytes.NewReader 避免下载路径整包拷贝。
	return io.NopCloser(bytes.NewReader(obj.data)), nil
}

// StatObject 轻量检查内存或本地磁盘对象是否存在，并返回对象大小与类型。
func (p *LocalProvider) StatObject(ctx context.Context, objectKey string) (*ObjectInfo, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return nil, err
	}

	if p.useFilesystem() {
		fullPath, err := p.resolveLocalFilePath(cleanedKey)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(fullPath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
			}
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
		}
		return &ObjectInfo{
			Size: info.Size(),
		}, nil
	}

	p.mu.RLock()
	obj, exists := p.objects[cleanedKey]
	p.mu.RUnlock()
	if !exists {
		return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
	}
	return &ObjectInfo{
		Size:        int64(len(obj.data)),
		ContentType: obj.contentType,
	}, nil
}

// ReadObjectHead 读取本地磁盘或内存对象前 maxBytes 字节供魔数探测，避免全量加载大文件。
func (p *LocalProvider) ReadObjectHead(ctx context.Context, objectKey string, maxBytes int64) ([]byte, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return nil, err
	}
	if maxBytes <= 0 {
		maxBytes = defaultHeadReadBytes
	}

	if p.useFilesystem() {
		fullPath, err := p.resolveLocalFilePath(cleanedKey)
		if err != nil {
			return nil, err
		}
		f, err := os.Open(fullPath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
			}
			return nil, err
		}
		defer f.Close()
		return io.ReadAll(io.LimitReader(f, maxBytes))
	}

	p.mu.RLock()
	obj, exists := p.objects[cleanedKey]
	p.mu.RUnlock()
	if !exists {
		return nil, xerr.NewCodeError(xerr.NotFound, "请求的对象文件不存在")
	}
	n := len(obj.data)
	if int64(n) > maxBytes {
		n = int(maxBytes)
	}
	out := make([]byte, n)
	copy(out, obj.data[:n])
	return out, nil
}

// DeleteObject 从内存或本地磁盘删除指定 objectKey 的对象。
func (p *LocalProvider) DeleteObject(ctx context.Context, objectKey string) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return err
	}

	if p.useFilesystem() {
		fullPath, err := p.resolveLocalFilePath(cleanedKey)
		if err != nil {
			return err
		}
		if err := os.Remove(fullPath); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}

	p.mu.Lock()
	delete(p.objects, cleanedKey)
	p.mu.Unlock()
	return nil
}

// PresignedPutURL 生成多租户隔离的对象 Key 以及带有 HMAC-SHA256 签名的本地预签名上传 URL。
func (p *LocalProvider) PresignedPutURL(ctx context.Context, originalFilename string, expires time.Duration) (string, string, error) {
	if ctx != nil && ctx.Err() != nil {
		return "", "", ctx.Err()
	}

	objectKey, err := buildTenantObjectKeyWithExts(ctx, originalFilename, p.cfg.AllowedExts)
	if err != nil {
		return "", "", err
	}
	signedURL, err := p.buildSignedURL("PUT", objectKey, expires)
	if err != nil {
		return "", "", err
	}
	return objectKey, signedURL, nil
}

// PresignedGetURL 为指定 objectKey 生成带有 HMAC-SHA256 签名的本地预签名下载 URL。
func (p *LocalProvider) PresignedGetURL(ctx context.Context, objectKey string, expires time.Duration) (string, error) {
	return p.PresignedGetURLWithOptions(ctx, objectKey, expires, PresignGetOptions{})
}

// PresignedGetURLWithOptions 为指定 objectKey 生成支持可选下载处置标记的本地预签名 GET URL。
// 当 disposition 为 "attachment" 时附加 download=1 并将其纳入 5 段 HMAC 签名载荷；为 "" 或 "inline" 时保持原 4 段载荷向后兼容。
func (p *LocalProvider) PresignedGetURLWithOptions(ctx context.Context, objectKey string, expires time.Duration, opts PresignGetOptions) (string, error) {
	if ctx != nil && ctx.Err() != nil {
		return "", ctx.Err()
	}

	cleanedKey, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return "", err
	}
	disp, err := normalizeLocalDisposition(opts.ResponseContentDisposition)
	if err != nil {
		return "", err
	}
	return p.buildSignedURLWithDisposition("GET", cleanedKey, expires, disp)
}

func normalizeLocalDisposition(raw string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" || trimmed == "inline" || strings.HasPrefix(trimmed, "inline;") {
		return "", nil
	}
	if trimmed == "attachment" || strings.HasPrefix(trimmed, "attachment;") {
		return "attachment", nil
	}
	return "", xerr.NewCodeError(xerr.RequestParamError, "不支持的 Content-Disposition 类型")
}

// buildSignedURL 使用 HMAC-SHA256 构造带有过期时间戳与签名的 URL。
func (p *LocalProvider) buildSignedURL(method string, objectKey string, expires time.Duration) (string, error) {
	return p.buildSignedURLWithDisposition(method, objectKey, expires, "")
}

func (p *LocalProvider) buildSignedURLWithDisposition(method string, objectKey string, expires time.Duration, disposition string) (string, error) {
	if expires == 0 {
		expires = DefaultPresignExpires
	}
	if expires < time.Second || expires > MaxPresignExpires {
		return "", xerr.NewCodeError(xerr.RequestParamError, "预签名有效期必须在 1 至 604800 秒之间")
	}
	expUnix := time.Now().UTC().Add(expires).Unix()
	var payload string
	if disposition == "" {
		payload = fmt.Sprintf("%s\n%s\n%s\n%d", strings.ToUpper(method), p.cfg.BucketName, objectKey, expUnix)
	} else {
		payload = fmt.Sprintf("%s\n%s\n%s\n%d\n%s", strings.ToUpper(method), p.cfg.BucketName, objectKey, expUnix, disposition)
	}

	mac := hmac.New(sha256.New, []byte(p.cfg.SecretKey))
	_, _ = mac.Write([]byte(payload))
	sig := hex.EncodeToString(mac.Sum(nil))

	q := url.Values{}
	q.Set("X-Blade-Algorithm", "HMAC-SHA256")
	q.Set("X-Blade-AccessKey", p.cfg.AccessKey)
	q.Set("X-Blade-Expires", strconv.FormatInt(expUnix, 10))
	q.Set("X-Blade-Signature", sig)
	if disposition == "attachment" {
		q.Set("download", "1")
	}

	baseURL := p.cfg.PublicEndpoint
	if baseURL == "" {
		baseURL = p.cfg.Endpoint
	}
	return fmt.Sprintf("%s/%s/%s?%s", baseURL, p.cfg.BucketName, escapeObjectKeyPath(objectKey), q.Encode()), nil
}

// VerifyGetSignature 校验本地对象的短期读取签名，签名绑定方法、桶、完整租户路径和过期时间。
func (p *LocalProvider) VerifyGetSignature(ctx context.Context, objectKey string, expires int64, signature string) error {
	return p.VerifyGetSignatureWithDisposition(ctx, objectKey, expires, signature, "")
}

// VerifyGetSignatureWithDisposition 校验本地对象的短期读取签名，同时校验下载处置标记（""/"inline" 走 4 段，"attachment" 走 5 段）。
func (p *LocalProvider) VerifyGetSignatureWithDisposition(ctx context.Context, objectKey string, expires int64, signature string, disposition string) error {
	key, err := cleanTenantObjectKey(ctx, objectKey)
	if err != nil {
		return err
	}
	if expires <= time.Now().UTC().Unix() {
		return xerr.NewCodeError(xerr.Forbidden, "资源链接已过期")
	}
	provided, err := hex.DecodeString(signature)
	if err != nil {
		return xerr.NewCodeError(xerr.Forbidden, "资源签名无效")
	}
	normDisp, dispErr := normalizeLocalDisposition(disposition)
	if dispErr != nil {
		return xerr.NewCodeError(xerr.Forbidden, "资源签名无效")
	}
	var payload string
	if normDisp == "" {
		payload = fmt.Sprintf("GET\n%s\n%s\n%d", p.cfg.BucketName, key, expires)
	} else {
		payload = fmt.Sprintf("GET\n%s\n%s\n%d\n%s", p.cfg.BucketName, key, expires, normDisp)
	}
	mac := hmac.New(sha256.New, []byte(p.cfg.SecretKey))
	_, _ = mac.Write([]byte(payload))
	if !hmac.Equal(provided, mac.Sum(nil)) {
		return xerr.NewCodeError(xerr.Forbidden, "资源签名无效")
	}
	return nil
}
