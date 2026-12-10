// Package oss 提供多租户隔离的统一对象存储抽象层，支持本地/内存存储驱动与标准 S3/MinIO 协议驱动。
package oss

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
)

const (
	// DriverLocal 本地文件系统存储驱动标识
	DriverLocal = "local"
	// DriverMemory 内存存储驱动标识（适用于单元测试或无状态临时存储）
	DriverMemory = "memory"
	// DriverS3 标准 AWS S3 协议存储驱动标识
	DriverS3 = "s3"
	// DriverMinIO MinIO 对象存储驱动标识（兼容 S3 V4 签名协议）
	DriverMinIO = "minio"

	// DefaultMaxFileSize 默认单文件最大上传字节数限制（20MB）
	DefaultMaxFileSize int64 = 20 * 1024 * 1024
	// DefaultDirectMaxFileSize 默认客户端直传单文件最大字节数限制（100 MiB）
	DefaultDirectMaxFileSize int64 = 100 * 1024 * 1024
	// MaxDirectMaxFileSize 客户端直传单文件允许配置的最大上限（500 MiB）
	MaxDirectMaxFileSize int64 = 500 * 1024 * 1024
	// DefaultBucketName 默认存储桶名称
	DefaultBucketName = "blade"
	// DefaultRegion 默认 S3 区域名称
	DefaultRegion = "us-east-1"
	// DefaultPresignExpires 默认预签名 URL 有效期（15 分钟）
	DefaultPresignExpires = 15 * time.Minute
	// MaxPresignExpiresSeconds 预签名 URL 最大有效期秒数（7 天，对齐 AWS S3 V4 上限）
	MaxPresignExpiresSeconds int64 = 604800
	// MaxPresignExpires 预签名 URL 最大有效期时长（7 天）
	MaxPresignExpires = time.Duration(MaxPresignExpiresSeconds) * time.Second
	// defaultHeadReadBytes ReadObjectHead 未指定上限时的默认读取字节数（512 字节）
	defaultHeadReadBytes int64 = 512
)

// DefaultAllowedExts 默认允许上传的安全文件扩展名白名单（全小写，含点号）。
var DefaultAllowedExts = []string{
	".jpg", ".jpeg", ".png", ".gif", ".webp",
	".pdf", ".doc", ".docx", ".xls", ".xlsx",
	".txt", ".zip",
}

// Config 定义统一对象存储组件的配置项。
type Config struct {
	// Driver 存储驱动类型：可选 "local", "memory", "s3", "minio"
	Driver string `json:"driver,default=local"`
	// Endpoint 对象存储服务访问端点（如 "http://127.0.0.1:9000"）
	Endpoint string `json:"endpoint,optional"`
	// PublicEndpoint 客户端直传与预签名下载对外暴露的根地址（如 "https://oss.example.com"）；为空时自动回落至 Endpoint
	PublicEndpoint string `json:"publicEndpoint,optional"`
	// UsePathStyle S3 协议是否使用 Path-Style 路径风格；为 nil 时默认 true（兼容 MinIO 与存量配置）
	UsePathStyle *bool `json:"usePathStyle,optional"`
	// DirectMaxFileSize 客户端预签名直传单文件最大字节数（默认 100 MiB，上限 500 MiB）
	DirectMaxFileSize int64 `json:"directMaxFileSize,optional"`
	// AccessKey 访问密钥 ID
	AccessKey string `json:"accessKey,optional"`
	// SecretKey 秘密访问密钥
	SecretKey string `json:"secretKey,optional"`
	// BucketName 存储桶名称
	BucketName string `json:"bucketName,default=blade"`
	// Region 存储桶所在区域
	Region string `json:"region,default=us-east-1"`
	// BaseDir 本地存储驱动的根目录路径（Driver="local" 时生效）
	BaseDir string `json:"baseDir,optional"`
	// MaxFileSize 允许上传的最大文件字节数（默认 20MB）
	MaxFileSize int64 `json:"maxFileSize,default=20971520"`
	// AllowedExts 允许上传的文件扩展名白名单
	AllowedExts []string `json:"allowedExts,optional"`
	// AllowedLocalRoot 服务端允许的动态本地存储根目录；设置后强制 BaseDir 位于该根目录的子目录内
	AllowedLocalRoot string `json:"allowedLocalRoot,optional"`
	// RequireLocalRoot 强制校验本地存储必须配置并受限于 AllowedLocalRoot（供租户动态配置使用）
	RequireLocalRoot bool `json:"requireLocalRoot,optional"`
	// AllowedEndpointHosts 服务端静态允许的内网/回环 S3 端点主机白名单（支持 host 或 host:port），不暴露给租户请求
	AllowedEndpointHosts []string `json:"allowedEndpointHosts,optional"`
	// AllowPrivateEndpoint 服务端静态允许连接回环或 RFC1918/ULA 私网 S3 端点（仅用于测试/受控内网，仍硬阻断云元数据与链路本地地址）
	AllowPrivateEndpoint bool `json:"allowPrivateEndpoint,optional"`
}

// normalize 补全 Config 的零值默认参数。
func (c Config) normalize() Config {
	cfg := c
	cfg.Driver = strings.ToLower(strings.TrimSpace(cfg.Driver))
	if cfg.Driver == "" {
		cfg.Driver = DriverLocal
	}
	cfg.Endpoint = strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	cfg.PublicEndpoint = strings.TrimRight(strings.TrimSpace(cfg.PublicEndpoint), "/")
	if cfg.PublicEndpoint == "" {
		cfg.PublicEndpoint = cfg.Endpoint
	}
	pathStyle := true
	if cfg.UsePathStyle != nil {
		pathStyle = *cfg.UsePathStyle
	}
	cfg.UsePathStyle = &pathStyle
	cfg.BucketName = strings.TrimSpace(cfg.BucketName)
	if cfg.BucketName == "" {
		cfg.BucketName = DefaultBucketName
	}
	cfg.Region = strings.TrimSpace(cfg.Region)
	if cfg.Region == "" {
		cfg.Region = DefaultRegion
	}
	if cfg.MaxFileSize <= 0 {
		cfg.MaxFileSize = DefaultMaxFileSize
	}
	if cfg.DirectMaxFileSize <= 0 {
		cfg.DirectMaxFileSize = DefaultDirectMaxFileSize
	} else if cfg.DirectMaxFileSize > MaxDirectMaxFileSize {
		cfg.DirectMaxFileSize = MaxDirectMaxFileSize
	}
	if len(cfg.AllowedExts) == 0 {
		cfg.AllowedExts = append([]string(nil), DefaultAllowedExts...)
	} else {
		normalized := make([]string, 0, len(cfg.AllowedExts))
		for _, ext := range cfg.AllowedExts {
			e := strings.ToLower(strings.TrimSpace(ext))
			if e == "" {
				continue
			}
			if !strings.HasPrefix(e, ".") {
				e = "." + e
			}
			normalized = append(normalized, e)
		}
		if len(normalized) == 0 {
			normalized = append([]string(nil), DefaultAllowedExts...)
		}
		cfg.AllowedExts = normalized
	}
	cfg.AllowedLocalRoot = strings.TrimSpace(cfg.AllowedLocalRoot)
	if len(cfg.AllowedEndpointHosts) > 0 {
		hosts := make([]string, 0, len(cfg.AllowedEndpointHosts))
		for _, host := range cfg.AllowedEndpointHosts {
			if h := strings.ToLower(strings.TrimSpace(host)); h != "" {
				hosts = append(hosts, h)
			}
		}
		cfg.AllowedEndpointHosts = hosts
	}
	return cfg
}

// OssFile 对标 SpringBlade BladeFile 的对象存储上传返回实体。
type OssFile struct {
	// Link 完整可访问的资源 URL
	Link string `json:"link"`
	// Domain 存储服务的域名或端点
	Domain string `json:"domain"`
	// Name 存储后的多租户隔离对象 Key（如 "000000/20261026/1850123456789_avatar.png"）
	Name string `json:"name"`
	// OriginalName 客户端上传时的原始文件名
	OriginalName string `json:"original_name"`
	// Size 文件字节大小
	Size int64 `json:"size"`
	// ContentType 文件 MIME 类型
	ContentType string `json:"content_type"`
}

// PresignedURLData 封装预签名 URL 接口响应载体。
type PresignedURLData struct {
	// ObjectKey 多租户隔离的对象存储 Key
	ObjectKey string `json:"object_key"`
	// URL 预签名上传或下载链接
	URL string `json:"url"`
	// Method 对应的操作类型（"PUT" 或 "GET"）
	Method string `json:"method"`
	// Expires 有效期秒数
	Expires int64 `json:"expires"`
}

// UsePathStyleEnabled 返回当前配置是否启用 S3 Path-Style 路径风格（nil 默认为 true）。
func (c Config) UsePathStyleEnabled() bool {
	return c.UsePathStyle == nil || *c.UsePathStyle
}

// ValidatePublicEndpoint 校验对外预签名根地址是否为合法 HTTP(S) URL，禁止 UserInfo、Query 与 Fragment。
func ValidatePublicEndpoint(raw string) (*url.URL, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n\x00?#") {
		return nil, xerr.NewCodeError(xerr.ResourcePublicEndpointInvalid, "PublicEndpoint 须为合法的 HTTP(S) 根地址且不得包含凭据、查询参数或锚点")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return nil, xerr.NewCodeError(xerr.ResourcePublicEndpointInvalid, "PublicEndpoint 地址解析失败")
	}
	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	if (scheme != "http" && scheme != "https") || parsed.Host == "" || parsed.Hostname() == "" {
		return nil, xerr.NewCodeError(xerr.ResourcePublicEndpointInvalid, "PublicEndpoint 仅支持合法的 http:// 或 https:// 地址")
	}
	if strings.ContainsAny(parsed.Hostname(), " \t\\") {
		return nil, xerr.NewCodeError(xerr.ResourcePublicEndpointInvalid, "PublicEndpoint 主机名无效")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.RawFragment != "" {
		return nil, xerr.NewCodeError(xerr.ResourcePublicEndpointInvalid, "PublicEndpoint 不得包含 UserInfo、Query 或 Fragment")
	}
	if port := strings.TrimSpace(parsed.Port()); port != "" {
		p, pErr := strconv.Atoi(port)
		if pErr != nil || p < 1 || p > 65535 {
			return nil, xerr.NewCodeError(xerr.ResourcePublicEndpointInvalid, "PublicEndpoint 端口号无效")
		}
	}
	parsed.Scheme = scheme
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return parsed, nil
}

// PresignPutOptions 定义客户端直传预签名 PUT URL 的可选约束参数。
type PresignPutOptions struct {
	// ContentLength 客户端申报的文件字节数；大于 0 时将 content-length 纳入签名头
	ContentLength int64
	// ContentType 可选的客户端上传 Content-Type 约束
	ContentType string
}

// PresignGetOptions 定义预签名 GET 下载 URL 的可选响应头覆盖参数。
type PresignGetOptions struct {
	// ResponseContentDisposition 可选的响应 Content-Disposition 覆盖值（如 RFC 5987 attachment）
	ResponseContentDisposition string
	// ResponseContentType 可选的响应 Content-Type 覆盖值
	ResponseContentType string
}

// ObjectInfo 表示对象元数据轻量探测结果（不含响应体内容）。
type ObjectInfo struct {
	Size        int64
	ContentType string
}

// ObjectStatter 是可选的对象元数据探测接口；S3/MinIO 通过 HTTP HEAD 实现，Local/Memory 通过本地元信息实现。
type ObjectStatter interface {
	StatObject(ctx context.Context, objectKey string) (*ObjectInfo, error)
}

// ObjectHeadReader 是可选的对象头部字节有界读取接口（用于文件头魔数嗅探）。
type ObjectHeadReader interface {
	ReadObjectHead(ctx context.Context, objectKey string, maxBytes int64) ([]byte, error)
}

// DirectPresigner 是支持带强约束参数的客户端直传与受控下载预签名的可选接口（S3/MinIO 实现）。
type DirectPresigner interface {
	// PresignedPutURLWithOptions 生成带约束条件的客户端直传 PUT 预签名 URL，并返回客户端必须携带的请求头集合。
	PresignedPutURLWithOptions(ctx context.Context, originalFilename string, expires time.Duration, opts PresignPutOptions) (objectKey string, uploadURL string, requiredHeaders map[string]string, err error)
	// PresignedGetURLWithOptions 生成支持响应头覆盖的受控下载 GET 预签名 URL。
	PresignedGetURLWithOptions(ctx context.Context, objectKey string, expires time.Duration, opts PresignGetOptions) (downloadURL string, err error)
}

// Provider 定义统一对象存储抽象接口。
type Provider interface {
	// PutObject 流式上传对象并返回包含访问链接与元信息的 OssFile
	PutObject(ctx context.Context, originalFilename string, reader io.Reader, size int64, contentType string) (*OssFile, error)
	// GetObject 根据对象 Key 获取对象内容流（调用方负责 Close）
	GetObject(ctx context.Context, objectKey string) (io.ReadCloser, error)
	// DeleteObject 根据对象 Key 删除存储对象
	DeleteObject(ctx context.Context, objectKey string) error
	// PresignedPutURL 生成客户端直传（PUT）预签名 URL 及分配的多租户对象 Key
	PresignedPutURL(ctx context.Context, originalFilename string, expires time.Duration) (objectKey string, uploadURL string, err error)
	// PresignedGetURL 生成受限对象临时下载（GET）预签名 URL
	PresignedGetURL(ctx context.Context, objectKey string, expires time.Duration) (downloadURL string, err error)
}

// NewProvider 根据配置初始化对应的对象存储驱动实例。
func NewProvider(cfg Config) (Provider, error) {
	normalized := cfg.normalize()
	switch normalized.Driver {
	case DriverLocal, DriverMemory:
		return NewLocalProvider(normalized)
	case DriverS3, DriverMinIO:
		return NewS3Provider(normalized)
	default:
		return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("不支持的对象存储驱动类型: %s", cfg.Driver))
	}
}

// BuildTenantObjectKey 使用默认扩展名白名单生成多租户安全隔离的对象存储路径。
// 格式为：<tenant_id>/<YYYYMMDD>/<snowflake_id>_<clean_filename>。
func BuildTenantObjectKey(ctx context.Context, originalFilename string) (string, error) {
	return buildTenantObjectKeyWithExts(ctx, originalFilename, DefaultAllowedExts)
}

// buildTenantObjectKeyWithExts 根据指定的扩展名白名单校验文件名并生成多租户安全对象 Key。
func buildTenantObjectKeyWithExts(ctx context.Context, originalFilename string, allowedExts []string) (string, error) {
	cleanName, err := sanitizeFilename(ctx, originalFilename, allowedExts)
	if err != nil {
		return "", err
	}

	tenantID := sanitizePathSegment(tenant.FromTenant(ctx))
	if tenantID == "" {
		tenantID = tenant.DefaultTenantID
	}

	dateStr := time.Now().Format("20060102")
	idStr := snowflake.GenIDString()
	return fmt.Sprintf("%s/%s/%s_%s", tenantID, dateStr, idStr, cleanName), nil
}

// sanitizeFilename 清理原始文件名以防御路径穿越攻击，并校验扩展名是否在允许的白名单内。
func sanitizeFilename(ctx context.Context, originalFilename string, allowedExts []string) (string, error) {
	trimmed := strings.TrimSpace(originalFilename)
	if trimmed == "" {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "文件名不能为空", "File name is required")
	}
	if strings.ContainsRune(trimmed, '\x00') {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "文件名包含非法字符", "The file name contains invalid characters")
	}

	// 统一将反斜杠替换为正斜杠后提取基础文件名，彻底剥离任何 ../ 或目录前缀
	normalized := strings.ReplaceAll(trimmed, "\\", "/")
	base := path.Base(normalized)
	base = filepath.Base(base)
	base = strings.TrimSpace(base)

	if base == "" || base == "." || base == ".." || strings.Contains(base, "/") || strings.Contains(base, "\\") {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "非法的文件名", "Invalid file name")
	}

	// 清理可能导致路径或 URL 注入的特殊控制字符
	var sb strings.Builder
	for _, r := range base {
		if r < 32 || r == 127 || r == ':' || r == '*' || r == '?' || r == '"' || r == '<' || r == '>' || r == '|' {
			sb.WriteByte('_')
		} else {
			sb.WriteRune(r)
		}
	}
	cleanName := strings.TrimSpace(sb.String())
	if cleanName == "" || cleanName == "." || cleanName == ".." || strings.Contains(cleanName, "..") || strings.HasPrefix(cleanName, ".") {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "非法的文件名", "Invalid file name")
	}

	ext := strings.ToLower(path.Ext(cleanName))
	stem := strings.TrimSpace(strings.TrimSuffix(cleanName, path.Ext(cleanName)))
	if stem == "" || ext == "" || !isExtAllowed(ext, allowedExts) {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "不支持的文件类型", "Unsupported file type")
	}

	return cleanName, nil
}

// isExtAllowed 检查文件扩展名是否在白名单内。
func isExtAllowed(ext string, allowedExts []string) bool {
	ext = strings.ToLower(strings.TrimSpace(ext))
	if ext == "" {
		return false
	}
	if len(allowedExts) == 0 {
		allowedExts = DefaultAllowedExts
	}
	for _, allowed := range allowedExts {
		a := strings.ToLower(strings.TrimSpace(allowed))
		if !strings.HasPrefix(a, ".") {
			a = "." + a
		}
		if ext == a {
			return true
		}
	}
	return false
}

// sanitizePathSegment 清理租户 ID 等路径段，防止通过伪造 Header 注入 ../。
func sanitizePathSegment(seg string) string {
	seg = strings.TrimSpace(seg)
	if seg == "" {
		return ""
	}
	var sb strings.Builder
	for _, r := range seg {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			sb.WriteRune(r)
		}
	}
	return sb.String()
}

// cleanTenantObjectKey 规范化对象 Key 并校验调用者租户，避免跨租户读取、删除或签名。
func cleanTenantObjectKey(ctx context.Context, objectKey string) (string, error) {
	key, err := cleanObjectKey(objectKey)
	if err != nil {
		return "", err
	}
	tenantID := sanitizePathSegment(tenant.FromTenant(ctx))
	if tenantID == "" {
		tenantID = tenant.DefaultTenantID
	}
	if !strings.HasPrefix(key, tenantID+"/") {
		return "", xerr.NewCodeError(xerr.Forbidden, "无权访问其他租户的对象")
	}
	return key, nil
}

// cleanObjectKey 校验并规范化对象存储 Key，拒绝空路径或包含 .. 的路径穿越请求。
func cleanObjectKey(objectKey string) (string, error) {
	trimmed := strings.TrimSpace(objectKey)
	if trimmed == "" || strings.ContainsRune(trimmed, '\x00') {
		return "", xerr.NewCodeError(xerr.RequestParamError, "无效的对象存储路径")
	}
	normalized := strings.ReplaceAll(trimmed, "\\", "/")
	for _, part := range strings.Split(normalized, "/") {
		if part == ".." || part == "." {
			return "", xerr.NewCodeError(xerr.RequestParamError, "对象路径包含非法的路径穿越字符")
		}
	}
	cleaned := strings.TrimPrefix(path.Clean(normalized), "/")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", xerr.NewCodeError(xerr.RequestParamError, "无效的对象存储路径")
	}
	return cleaned, nil
}

var ossCopyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 32*1024)
		return &buf
	},
}

func validateUploadBounds(ctx context.Context, reader io.Reader, declaredSize, maxFileSize int64) (int64, error) {
	if maxFileSize <= 0 {
		maxFileSize = DefaultMaxFileSize
	}
	if declaredSize > maxFileSize {
		return 0, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "文件大小超出限制（最大允许 %d 字节）", "The file exceeds the limit of %d bytes"), maxFileSize))
	}
	if reader == nil {
		return 0, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "文件内容不能为空", "The file is empty")
	}
	return maxFileSize, nil
}

// readBounded 流式读取数据并严格校验文件大小上限（防止客户端伪造 size 绕过限制）。
func readBounded(ctx context.Context, reader io.Reader, declaredSize int64, maxFileSize int64) ([]byte, error) {
	limit, err := validateUploadBounds(ctx, reader, declaredSize, maxFileSize)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	if declaredSize > 0 {
		initCap := declaredSize
		if initCap > 1<<20 {
			initCap = 1 << 20
		}
		buf.Grow(int(initCap))
	}

	chunkPtr := ossCopyBufPool.Get().(*[]byte)
	defer ossCopyBufPool.Put(chunkPtr)
	chunk := *chunkPtr

	limited := io.LimitReader(reader, limit+1)
	for {
		n, readErr := limited.Read(chunk)
		if n > 0 {
			buf.Write(chunk[:n])
			if int64(buf.Len()) > limit {
				return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "文件大小超出限制（最大允许 %d 字节）", "The file exceeds the limit of %d bytes"), limit))
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
	}
	return buf.Bytes(), nil
}

// ResolveSafeContentType 忽略不可信的客户端 MIME 声明，按白名单扩展名与文件魔数推断安全的 Content-Type。
func ResolveSafeContentType(declaredContentType, filename string, data []byte) string {
	return resolveContentType(declaredContentType, filename, data)
}

// resolveContentType 忽略不可信的客户端 MIME 声明，按白名单扩展名与文件魔数推断安全的 Content-Type。
func resolveContentType(_ string, filename string, data []byte) string {
	ext := strings.ToLower(path.Ext(strings.TrimSpace(filename)))
	switch ext {
	case ".pdf":
		if bytes.HasPrefix(data, []byte("%PDF-")) {
			return "application/pdf"
		}
		return "application/octet-stream"
	case ".jpg", ".jpeg":
		if http.DetectContentType(data) == "image/jpeg" {
			return "image/jpeg"
		}
		return "application/octet-stream"
	case ".png":
		if http.DetectContentType(data) == "image/png" {
			return "image/png"
		}
		return "application/octet-stream"
	case ".gif":
		if http.DetectContentType(data) == "image/gif" {
			return "image/gif"
		}
		return "application/octet-stream"
	case ".webp":
		if http.DetectContentType(data) == "image/webp" {
			return "image/webp"
		}
		return "application/octet-stream"
	default:
		return "application/octet-stream"
	}
}
