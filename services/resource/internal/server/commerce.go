// Package server 提供商城内部使用的 S3/MinIO 不可变私有资料托管与短期预签名直链签发。
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/resource/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	commercePrivate          = "commerce_private"
	coverStatTimeout         = 5 * time.Second
	commerceAssetStatTimeout = 5 * time.Second
)

func commerceError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, "资料服务暂不可用，请稍后重试")
}

func (s *ResourceServer) commerceCaller(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	tid, uid := md.Get(rpc.MetadataTenantID), md.Get(rpc.MetadataUserID)
	c := jwt.FromClaims(ctx)
	if len(tid) != 1 || len(uid) != 1 || tid[0] == "" || c == nil || c.UserID <= 0 || c.TenantID != tid[0] || strconv.FormatInt(c.UserID, 10) != uid[0] || tenant.FromTenant(ctx) != tid[0] {
		return status.Error(codes.Unauthenticated, "缺少明确身份")
	}
	if s.svcCtx.DB == nil {
		return status.Error(codes.Unavailable, "资料元数据不可用")
	}
	return nil
}

func isValidSHA256Hex(s string) bool {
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

func normalizeObjectETag(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.Trim(s, `"`)
	return strings.TrimSpace(s)
}

func s3ObjectDigest(storageFingerprint, objectKey string, size int64, etag string) string {
	normalizedETag := normalizeObjectETag(etag)
	sum := sha256.Sum256([]byte("s3-object-v1\x00" + storageFingerprint + "\x00" + objectKey + "\x00" + strconv.FormatInt(size, 10) + "\x00" + normalizedETag))
	return hex.EncodeToString(sum[:])
}

type s3PrivateCapabilities struct {
	provider   oss.Provider
	presigner  oss.DirectPresigner
	statter    oss.ObjectStatter
	headReader oss.ObjectHeadReader
	cfg        oss.Config
}

func (s *ResourceServer) s3PrivateProviderDB(ctx context.Context, db *gorm.DB, a model.Attach, lockShare bool) (s3PrivateCapabilities, error) {
	row, cfg, err := s.resolveAttachmentConfigDB(ctx, db, a, lockShare)
	if err != nil {
		return s3PrivateCapabilities{}, err
	}
	driver := normalizeDriver(cfg.Driver)
	if driver != oss.DriverS3 && driver != oss.DriverMinIO {
		return s3PrivateCapabilities{}, status.Error(codes.FailedPrecondition, "当前存储不支持 S3/MinIO 私有资料托管")
	}
	var p oss.Provider
	if row == nil {
		if s.svcCtx.DefaultProvider == nil {
			return s3PrivateCapabilities{}, status.Error(codes.FailedPrecondition, "原默认存储已变更，请恢复原存储配置")
		}
		p = s.svcCtx.DefaultProvider
	} else {
		p, err = s.providerForModelConfig(ctx, *row, cfg)
		if err != nil {
			return s3PrivateCapabilities{}, status.Error(codes.FailedPrecondition, "原存储驱动不可用")
		}
	}
	presigner, okP := p.(oss.DirectPresigner)
	statter, okS := p.(oss.ObjectStatter)
	headReader, okH := p.(oss.ObjectHeadReader)
	if !okP || !okS || !okH {
		return s3PrivateCapabilities{}, status.Error(codes.FailedPrecondition, "当前存储驱动不支持 S3/MinIO 私有资料托管")
	}
	return s3PrivateCapabilities{
		provider:   p,
		presigner:  presigner,
		statter:    statter,
		headReader: headReader,
		cfg:        cfg,
	}, nil
}

func (s *ResourceServer) statCoverObject(ctx context.Context, db *gorm.DB, a model.Attach) error {
	row, cfg, err := s.resolveAttachmentConfigDB(ctx, db, a, true)
	if err != nil {
		return err
	}
	var p oss.Provider
	if row == nil {
		if s.svcCtx.DefaultProvider == nil {
			return status.Error(codes.FailedPrecondition, "原默认存储已变更，请恢复原存储配置")
		}
		p = s.svcCtx.DefaultProvider
	} else {
		p, err = s.providerForModelConfig(ctx, *row, cfg)
		if err != nil {
			return status.Error(codes.FailedPrecondition, "原存储驱动不可用")
		}
	}
	statter, ok := p.(oss.ObjectStatter)
	if !ok {
		return status.Error(codes.FailedPrecondition, "当前存储驱动不支持封面元数据校验")
	}
	statCtx, cancel := context.WithTimeout(ctx, coverStatTimeout)
	defer cancel()
	info, statErr := statter.StatObject(statCtx, a.Name)
	if statErr != nil {
		return status.Error(codes.Unavailable, "封面暂不可用")
	}
	if info.Size <= 0 || info.Size > v1.CommerceCoverMaxBytes || info.Size != a.AttachSize {
		return status.Error(codes.FailedPrecondition, "封面内容不可用")
	}
	return nil
}

// RegisterCommerceAsset 冻结 S3/MinIO 私有资料用途、版本与 ETag 指纹；重复注册保持原版本，失败不退回公开用途。
func (s *ResourceServer) RegisterCommerceAsset(ctx context.Context, r *v1.RegisterCommerceAssetRequest) (*v1.RegisterCommerceAssetResponse, error) {
	if e := s.commerceCaller(ctx); e != nil {
		return nil, e
	}
	if r.GetAttachId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "附件ID无效")
	}

	// 1. 事务外完成元数据预读、S3 StatObject(Size+ETag) 与 512B 头部安全探测，避免远端 I/O 占用行锁。
	var pre model.Attach
	if e := s.svcCtx.DB.WithContext(database.WithSensitiveSQL(ctx)).
		Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId).
		Take(&pre).Error; e != nil {
		return nil, status.Error(codes.NotFound, "资料不存在或不可用")
	}
	if pre.Purpose != "" && pre.Purpose != "general" && pre.Purpose != commercePrivate {
		return nil, status.Error(codes.FailedPrecondition, "附件用途不可变")
	}
	if !utf8.ValidString(pre.OriginalName) || utf8.RuneCountInString(pre.OriginalName) > 200 {
		return nil, status.Error(codes.InvalidArgument, "资料名称超限")
	}
	if pre.AttachSize <= 0 {
		return nil, status.Error(codes.FailedPrecondition, "资料内容校验失败")
	}
	caps, e := s.s3PrivateProviderDB(ctx, s.svcCtx.DB, pre, false)
	if e != nil {
		return nil, commerceError(e)
	}
	if s.testOnObjectDigest != nil {
		s.testOnObjectDigest()
	}
	info, statErr := caps.statter.StatObject(ctx, pre.Name)
	if statErr != nil {
		return nil, status.Error(codes.Unavailable, "资料对象暂不可用")
	}
	if info.Size <= 0 || info.Size != pre.AttachSize {
		return nil, status.Error(codes.FailedPrecondition, "资料内容校验失败")
	}
	head, headErr := caps.headReader.ReadObjectHead(ctx, pre.Name, directUploadHeadReadBytes)
	if headErr != nil {
		return nil, status.Error(codes.Unavailable, "资料对象暂不可用")
	}
	if _, contentErr := validateUploadedObjectContent(pre.ContentType, pre.OriginalName, head, caps.cfg.AllowedExts); contentErr != nil {
		return nil, commerceError(contentErr)
	}
	preETag := normalizeObjectETag(info.ETag)
	hash := s3ObjectDigest(pre.StorageFingerprint, pre.Name, info.Size, preETag)
	if pre.Purpose == commercePrivate {
		preSHA := strings.TrimSpace(pre.ContentSHA256)
		if hash != preSHA || pre.ResourceVersion == "" {
			return nil, status.Error(codes.FailedPrecondition, "资料版本校验失败")
		}
		return &v1.RegisterCommerceAssetResponse{
			AttachId:        pre.ID.Int64(),
			ResourceVersion: pre.ResourceVersion,
			DisplayName:     pre.OriginalName,
			ContentSha256:   preSHA,
		}, nil
	}

	// 2. 短事务内加 FOR UPDATE 复核元数据未漂移，并做轻量 StatObject(5s) 复核 Size 与 ETag 防 TOCTOU 竞态。
	var a model.Attach
	e = s.svcCtx.DB.WithContext(database.WithSensitiveSQL(ctx)).Transaction(func(tx *gorm.DB) error {
		if e := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId).
			Take(&a).Error; e != nil {
			return status.Error(codes.NotFound, "资料不存在或不可用")
		}
		if a.Purpose != "" && a.Purpose != "general" && a.Purpose != commercePrivate {
			return status.Error(codes.FailedPrecondition, "附件用途不可变")
		}
		if !utf8.ValidString(a.OriginalName) || utf8.RuneCountInString(a.OriginalName) > 200 {
			return status.Error(codes.InvalidArgument, "资料名称超限")
		}
		if a.Name != pre.Name ||
			a.OriginalName != pre.OriginalName ||
			a.AttachSize != pre.AttachSize ||
			a.StorageConfigID != pre.StorageConfigID ||
			a.StorageFingerprint != pre.StorageFingerprint {
			return status.Error(codes.Aborted, "资料已变更，请重试")
		}
		txCaps, e := s.s3PrivateProviderDB(ctx, tx, a, true)
		if e != nil {
			return e
		}
		if storageFingerprint(txCaps.cfg) != storageFingerprint(caps.cfg) {
			return status.Error(codes.Aborted, "资料存储已变更，请重试")
		}
		statCtx, cancel := context.WithTimeout(ctx, commerceAssetStatTimeout)
		txInfo, txStatErr := txCaps.statter.StatObject(statCtx, a.Name)
		cancel()
		if txStatErr != nil {
			return status.Error(codes.Unavailable, "资料对象暂不可用")
		}
		if txInfo.Size != info.Size || normalizeObjectETag(txInfo.ETag) != preETag {
			return status.Error(codes.Aborted, "资料对象已变更，请重试")
		}
		if a.Purpose == commercePrivate {
			aSHA := strings.TrimSpace(a.ContentSHA256)
			if hash != aSHA || a.ResourceVersion == "" {
				return status.Error(codes.FailedPrecondition, "资料版本校验失败")
			}
			a.ContentSHA256 = aSHA
			return nil
		}
		a.Purpose, a.ResourceVersion, a.ContentSHA256 = commercePrivate, snowflake.NextID().String(), hash
		q := tx.Table("blade_attach").
			Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND purpose IN ('','general')", a.TenantID, a.ID).
			Updates(map[string]any{
				"purpose":          a.Purpose,
				"resource_version": a.ResourceVersion,
				"content_sha256":   hash,
				"link":             "",
				"domain":           "",
				"update_user":      jwt.FromClaims(ctx).UserID,
				"update_time":      time.Now().UTC(),
			})
		if q.Error != nil || q.RowsAffected != 1 {
			return status.Error(codes.Aborted, "资料已变更，请重试")
		}
		return nil
	})
	if e != nil {
		return nil, commerceError(e)
	}
	return &v1.RegisterCommerceAssetResponse{
		AttachId:        a.ID.Int64(),
		ResourceVersion: a.ResourceVersion,
		DisplayName:     a.OriginalName,
		ContentSha256:   a.ContentSHA256,
	}, nil
}

// ValidateCommerceCover 通过零全量拉取的 StatObject + 512B 头部探测将公开附件冻结为封面用途，避免同一附件混用。
func (s *ResourceServer) ValidateCommerceCover(ctx context.Context, r *v1.RegisterCommerceAssetRequest) (*v1.RegisterCommerceAssetResponse, error) {
	if e := s.commerceCaller(ctx); e != nil {
		return nil, e
	}
	if r.GetAttachId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "附件ID无效")
	}

	// 1. 事务外完成封面 StatObject + 512B Range 光栅格式校验，避免对象存储读取占用数据库行锁。
	var pre model.Attach
	if e := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId).
		Take(&pre).Error; e != nil {
		return nil, status.Error(codes.NotFound, "封面不存在")
	}
	if pre.Purpose != "" && pre.Purpose != "general" && pre.Purpose != publicCover {
		return nil, status.Error(codes.PermissionDenied, "私有资料不能用作公开封面")
	}
	if _, e := s.validateCommerceCoverHead(ctx, s.svcCtx.DB, pre); e != nil {
		return nil, commerceError(e)
	}

	// 2. 短事务加 FOR UPDATE 复核元数据未漂移，并执行轻量 StatObject(5s) 防 DeleteAttaches TOCTOU 竞态。
	var a model.Attach
	e := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if e := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId).
			Take(&a).Error; e != nil {
			return status.Error(codes.NotFound, "封面不存在")
		}
		if a.Purpose != "" && a.Purpose != "general" && a.Purpose != publicCover {
			return status.Error(codes.PermissionDenied, "私有资料不能用作公开封面")
		}
		if a.Name != pre.Name ||
			a.OriginalName != pre.OriginalName ||
			a.AttachSize != pre.AttachSize ||
			a.StorageConfigID != pre.StorageConfigID ||
			a.StorageFingerprint != pre.StorageFingerprint {
			return status.Error(codes.Aborted, "封面已变更")
		}
		if e := s.statCoverObject(ctx, tx, a); e != nil {
			return e
		}
		if a.Purpose == publicCover {
			return nil
		}
		q := tx.Table("blade_attach").
			Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0 AND purpose IN ('','general')", a.TenantID, a.ID).
			Updates(map[string]any{
				"purpose":     publicCover,
				"update_user": jwt.FromClaims(ctx).UserID,
				"update_time": time.Now().UTC(),
			})
		if q.Error != nil || q.RowsAffected != 1 {
			return status.Error(codes.Aborted, "封面已变更")
		}
		return nil
	})
	if e != nil {
		return nil, commerceError(e)
	}
	return &v1.RegisterCommerceAssetResponse{AttachId: a.ID.Int64(), DisplayName: a.OriginalName}, nil
}

// SignCommerceAsset 只为 Commerce 已验证的当前买家签发 60 秒 S3/MinIO attachment 预签名直链，不返回长期地址。
func (s *ResourceServer) SignCommerceAsset(ctx context.Context, r *v1.SignCommerceAssetRequest) (*v1.SignCommerceAssetResponse, error) {
	if e := s.commerceCaller(ctx); e != nil {
		return nil, e
	}
	if r == nil || r.AttachId <= 0 || r.EntitlementId <= 0 || r.BuyerId != jwt.FromClaims(ctx).UserID || r.Expires != 60 {
		return nil, status.Error(codes.InvalidArgument, "资料签名参数无效")
	}
	var a model.Attach
	if e := s.svcCtx.DB.WithContext(database.WithSensitiveSQL(ctx)).
		Where("tenant_id = ? AND id = ? AND purpose = ? AND resource_version = ? AND status = 1 AND is_deleted = 0",
			tenant.FromTenant(ctx), r.AttachId, commercePrivate, r.ResourceVersion).
		Take(&a).Error; e != nil {
		return nil, status.Error(codes.FailedPrecondition, "资料版本不可用")
	}
	sha := strings.TrimSpace(a.ContentSHA256)
	if !isValidSHA256Hex(sha) {
		return nil, status.Error(codes.FailedPrecondition, "资料版本不可用")
	}
	caps, e := s.s3PrivateProviderDB(ctx, s.svcCtx.DB, a, false)
	if e != nil {
		return nil, commerceError(e)
	}
	opts := oss.PresignGetOptions{
		ResponseContentDisposition: formatAttachmentContentDisposition(a.OriginalName),
		ResponseContentType:        normalizePresignResponseContentType(a.ContentType),
	}
	downloadURL, err := caps.presigner.PresignedGetURLWithOptions(ctx, a.Name, 60*time.Second, opts)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return &v1.SignCommerceAssetResponse{Url: downloadURL, ExpiresIn: 60}, nil
}
