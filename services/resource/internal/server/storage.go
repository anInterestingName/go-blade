// Package server 以附件上传时的持久化归属定位对象，禁止回退到其他存储。
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"strings"

	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/resource/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func storageFingerprint(c oss.Config) string {
	driver := normalizeDriver(c.Driver)
	if driver == "" {
		driver = oss.DriverS3
	}
	bucket := strings.TrimSpace(c.BucketName)
	if bucket == "" {
		bucket = oss.DefaultBucketName
	}
	region := strings.TrimSpace(c.Region)
	if region == "" {
		region = oss.DefaultRegion
	}
	// 保持 5 元素结构（第 5 位为历史已废弃的 baseDir 空串），保证既有 S3/MinIO 附件指纹 100% 兼容。
	data, _ := json.Marshal([]string{driver, strings.TrimRight(strings.TrimSpace(c.Endpoint), "/"), bucket, region, ""})
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func modelStorageConfig(m model.OssConfig, base oss.Config) oss.Config {
	usePathStyle := m.UsePathStyle != 0
	directMaxFileSize := m.MaxFileSize
	if directMaxFileSize <= 0 {
		directMaxFileSize = base.DirectMaxFileSize
	}
	c := oss.Config{
		Driver:               normalizeDriver(m.Category),
		Endpoint:             m.Endpoint,
		PublicEndpoint:       m.PublicEndpoint,
		UsePathStyle:         &usePathStyle,
		DirectMaxFileSize:    directMaxFileSize,
		AccessKey:            m.AccessKey,
		SecretKey:            m.SecretKey.String(),
		BucketName:           m.BucketName,
		Region:               m.Region,
		MaxFileSize:          base.MaxFileSize,
		AllowedExts:          base.AllowedExts,
		AllowedEndpointHosts: base.AllowedEndpointHosts,
		AllowPrivateEndpoint: base.AllowPrivateEndpoint,
	}
	return c
}

func normalizeDriver(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "minio":
		return oss.DriverMinIO
	case "2", "s3":
		return oss.DriverS3
	default:
		return strings.ToLower(strings.TrimSpace(v))
	}
}

func validateStorage(ctx context.Context, m model.OssConfig, base oss.Config) error {
	c := modelStorageConfig(m, base)
	switch c.Driver {
	case oss.DriverS3, oss.DriverMinIO:
		u, err := url.Parse(c.Endpoint)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return status.Error(codes.InvalidArgument, "存储端点须为不含凭据或查询参数的 HTTP(S) 地址")
		}
		if c.AccessKey == "" || c.SecretKey == "" || c.SecretKey == "******" || c.BucketName == "" {
			return status.Error(codes.InvalidArgument, "S3/MinIO 需要访问密钥、秘密密钥和存储桶")
		}
		if err := httputil.ValidateRemoteEndpoint(ctx, c.Endpoint, httputil.RemoteEndpointOptions{
			AllowPrivateEndpoint: base.AllowPrivateEndpoint,
			AllowedEndpointHosts: base.AllowedEndpointHosts,
		}); err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		if strings.TrimSpace(c.PublicEndpoint) != "" {
			if _, err := oss.ValidatePublicEndpoint(c.PublicEndpoint); err != nil {
				return xerr.ToGrpcError(err)
			}
		}
	default:
		return status.Error(codes.InvalidArgument, "仅支持 S3 或 MinIO 对象存储驱动")
	}
	return nil
}

func (s *ResourceServer) providerForConfig(ctx context.Context, row model.OssConfig) (oss.Provider, error) {
	return s.providerForModelConfig(ctx, row, modelStorageConfig(row, s.svcCtx.Config.OSS))
}

func (s *ResourceServer) providerForModelConfig(ctx context.Context, row model.OssConfig, cfg oss.Config) (oss.Provider, error) {
	// 摘要包含密钥以使轮换立即生效，但摘要和密钥均不返回客户端。
	raw, _ := json.Marshal(cfg)
	h := sha256.Sum256(raw)
	key := tenant.FromTenant(ctx) + ":" + row.ID.String() + ":" + hex.EncodeToString(h[:])
	return s.svcCtx.LoadStorageProvider(key, func() (oss.Provider, error) { return oss.NewProvider(cfg) })
}

func (s *ResourceServer) uploadStorage(ctx context.Context, db *gorm.DB, code string) (oss.Provider, model.Attach, error) {
	p, identity, _, err := s.uploadStorageWithConfig(ctx, db, code)
	return p, identity, err
}

func (s *ResourceServer) uploadStorageWithConfig(ctx context.Context, db *gorm.DB, code string) (oss.Provider, model.Attach, oss.Config, error) {
	p, identity, cfg, _, err := s.uploadStorageWithConfigAndCode(ctx, db, code)
	return p, identity, cfg, err
}

func (s *ResourceServer) uploadStorageWithConfigAndCode(ctx context.Context, db *gorm.DB, code string) (oss.Provider, model.Attach, oss.Config, string, error) {
	defaultCfg := s.svcCtx.Config.OSS
	var identity model.Attach
	if db != nil {
		var row model.OssConfig
		q := db.WithContext(ctx).Where("tenant_id = ? AND is_deleted = 0", tenant.FromTenant(ctx))
		if code = strings.TrimSpace(code); code != "" {
			q = q.Where("oss_code = ?", code)
		} else {
			q = q.Where("status = 2")
		}
		err := q.Order("id desc").First(&row).Error
		if err == nil {
			cfg := modelStorageConfig(row, defaultCfg)
			p, pErr := s.providerForModelConfig(ctx, row, cfg)
			if pErr != nil {
				return nil, identity, oss.Config{}, "", status.Error(codes.FailedPrecondition, "存储驱动不可用，请检查 S3/MinIO 配置")
			}
			identity.StorageConfigID = row.ID
			identity.StorageFingerprint = storageFingerprint(cfg)
			return p, identity, cfg, row.OssCode, nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, identity, oss.Config{}, "", status.Error(codes.Unavailable, "存储配置读取失败")
		}
		if code != "" {
			return nil, identity, oss.Config{}, "", status.Error(codes.NotFound, "指定存储配置不存在")
		}
	}
	if s.svcCtx.DefaultProvider == nil {
		return nil, identity, oss.Config{}, "", status.Error(codes.FailedPrecondition, i18n.Text(ctx,
			"当前租户尚未启用有效的 S3/MinIO 对象存储，请先在「对象存储」配置并启用",
			"No active S3/MinIO object storage is configured for this tenant",
		))
	}
	identity.StorageFingerprint = storageFingerprint(defaultCfg)
	return s.svcCtx.DefaultProvider, identity, defaultCfg, "", nil
}

func (s *ResourceServer) attachmentProvider(ctx context.Context, a model.Attach) (oss.Provider, error) {
	return s.attachmentProviderDB(ctx, s.svcCtx.DB, a)
}

func (s *ResourceServer) attachmentProviderDB(ctx context.Context, db *gorm.DB, a model.Attach) (oss.Provider, error) {
	p, _, err := s.attachmentProviderConfigDB(ctx, db, a)
	return p, err
}

func (s *ResourceServer) resolveAttachmentConfigDB(ctx context.Context, db *gorm.DB, a model.Attach, lockShare bool) (*model.OssConfig, oss.Config, error) {
	if a.StorageFingerprint == "" {
		return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "存量附件尚未核对原存储归属")
	}
	if a.StorageConfigID == 0 {
		if s.svcCtx.DefaultProvider == nil {
			return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "原默认存储已变更，请恢复原存储配置")
		}
		cfg := s.svcCtx.Config.OSS
		if a.StorageFingerprint != storageFingerprint(cfg) {
			return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "原默认存储已变更，请恢复原存储配置")
		}
		return nil, cfg, nil
	}
	var row model.OssConfig
	q := db.WithContext(ctx)
	if lockShare {
		q = q.Clauses(clause.Locking{Strength: "SHARE"})
	}
	if err := q.Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), a.StorageConfigID).First(&row).Error; err != nil {
		return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "原存储配置不可用")
	}
	cfg := modelStorageConfig(row, s.svcCtx.Config.OSS)
	if a.StorageFingerprint != storageFingerprint(cfg) {
		return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "附件原存储位置已变更")
	}
	return &row, cfg, nil
}

func (s *ResourceServer) attachmentProviderConfigDB(ctx context.Context, db *gorm.DB, a model.Attach) (oss.Provider, oss.Config, error) {
	row, cfg, err := s.resolveAttachmentConfigDB(ctx, db, a, false)
	if err != nil {
		return nil, oss.Config{}, err
	}
	if row == nil {
		if s.svcCtx.DefaultProvider == nil {
			return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "原默认存储已变更，请恢复原存储配置")
		}
		return s.svcCtx.DefaultProvider, cfg, nil
	}
	p, err := s.providerForModelConfig(ctx, *row, cfg)
	if err != nil {
		return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "原存储驱动不可用")
	}
	return p, cfg, nil
}
