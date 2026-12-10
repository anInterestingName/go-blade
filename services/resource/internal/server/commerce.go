// Package server 提供商城内部使用的不可变私有资料托管与独立短期签名。
package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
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
	"github.com/go-blade/services/resource/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const commercePrivate = "commerce_private"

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

func (s *ResourceServer) commerceKey() ([]byte, error) {
	key, e := base64.StdEncoding.DecodeString(s.svcCtx.Config.CommerceDownloadKey)
	if e != nil || len(key) != 32 {
		return nil, status.Error(codes.FailedPrecondition, "私有资料签名未配置")
	}
	return key, nil
}

// localPrivate 只接受可验证为应用受控读取的持久本地Provider，拒绝无法证明私有性的远端桶。
func (s *ResourceServer) localPrivate(ctx context.Context, a model.Attach) (oss.Provider, error) {
	return s.localPrivateDB(ctx, s.svcCtx.DB, a)
}

func (s *ResourceServer) localPrivateDB(ctx context.Context, db *gorm.DB, a model.Attach) (oss.Provider, error) {
	p, _, err := s.localPrivateWithConfigDB(ctx, db, a)
	return p, err
}

func (s *ResourceServer) localPrivateWithConfigDB(ctx context.Context, db *gorm.DB, a model.Attach) (oss.Provider, oss.Config, error) {
	row, cfg, e := s.resolveAttachmentConfigDB(ctx, db, a, false)
	if e != nil {
		return nil, oss.Config{}, e
	}
	if cfg.Driver != oss.DriverLocal || cfg.BaseDir == "" {
		return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "当前存储尚不支持可验证的私有托管")
	}
	var p oss.Provider
	if row == nil {
		if s.svcCtx.DefaultProvider == nil {
			return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "原默认存储已变更，请恢复原存储配置")
		}
		p = s.svcCtx.DefaultProvider
	} else {
		p, e = s.providerForModelConfig(ctx, *row, cfg)
		if e != nil {
			return nil, oss.Config{}, e
		}
	}
	if _, ok := p.(*oss.LocalProvider); !ok {
		return nil, oss.Config{}, status.Error(codes.FailedPrecondition, "资料存储不支持私有托管")
	}
	return p, cfg, nil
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

func statLocalObject(cfg oss.Config, a model.Attach) error {
	baseDir := strings.TrimSpace(cfg.BaseDir)
	if baseDir == "" {
		return status.Error(codes.FailedPrecondition, "当前存储尚不支持可验证的私有托管")
	}
	trimmedKey := strings.TrimSpace(a.Name)
	if trimmedKey == "" || strings.ContainsRune(trimmedKey, '\x00') {
		return status.Error(codes.Unavailable, "资料对象暂不可用")
	}
	normalized := strings.ReplaceAll(trimmedKey, "\\", "/")
	for _, part := range strings.Split(normalized, "/") {
		if part == ".." || part == "." {
			return status.Error(codes.Unavailable, "资料对象暂不可用")
		}
	}
	baseAbs, err := filepath.Abs(baseDir)
	if err != nil {
		return status.Error(codes.Unavailable, "资料对象暂不可用")
	}
	if resolved, evalErr := filepath.EvalSymlinks(baseAbs); evalErr == nil {
		baseAbs = resolved
	}
	target := filepath.Join(baseAbs, filepath.FromSlash(strings.TrimPrefix(normalized, "/")))
	if resolvedTarget, evalErr := filepath.EvalSymlinks(target); evalErr == nil {
		target = resolvedTarget
	} else if !errors.Is(evalErr, os.ErrNotExist) {
		return status.Error(codes.Unavailable, "资料对象暂不可用")
	}
	rel, err := filepath.Rel(baseAbs, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return status.Error(codes.Unavailable, "资料对象暂不可用")
	}
	info, err := os.Stat(target)
	if err != nil {
		return status.Error(codes.Unavailable, "资料对象暂不可用")
	}
	if !info.Mode().IsRegular() || info.Size() != a.AttachSize {
		return status.Error(codes.FailedPrecondition, "资料内容校验失败")
	}
	return nil
}

func (s *ResourceServer) statCoverObject(ctx context.Context, db *gorm.DB, a model.Attach) error {
	row, cfg, err := s.resolveAttachmentConfigDB(ctx, db, a, true)
	if err != nil {
		return err
	}
	if cfg.Driver == oss.DriverLocal && strings.TrimSpace(cfg.BaseDir) != "" {
		if err := statLocalObject(cfg, a); err != nil {
			if status.Code(err) == codes.FailedPrecondition {
				return status.Error(codes.FailedPrecondition, "封面内容不可用")
			}
			return status.Error(codes.Unavailable, "封面暂不可用")
		}
		return nil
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
			return err
		}
	}
	statCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if statter, ok := p.(oss.ObjectStatter); ok {
		info, statErr := statter.StatObject(statCtx, a.Name)
		if statErr != nil {
			return status.Error(codes.Unavailable, "封面暂不可用")
		}
		if info.Size >= 0 && info.Size != a.AttachSize {
			return status.Error(codes.FailedPrecondition, "封面内容不可用")
		}
		return nil
	}
	r, err := p.GetObject(statCtx, a.Name)
	if err != nil {
		return status.Error(codes.Unavailable, "封面暂不可用")
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(r, 64*1024))
	_ = r.Close()
	return nil
}

func objectDigest(ctx context.Context, p oss.Provider, a model.Attach) (string, error) {
	r, e := p.GetObject(ctx, a.Name)
	if e != nil {
		return "", status.Error(codes.Unavailable, "资料对象暂不可用")
	}
	defer r.Close()
	h := sha256.New()
	n, e := io.Copy(h, io.LimitReader(r, oss.DefaultMaxFileSize+1))
	if e != nil || n != a.AttachSize || n > oss.DefaultMaxFileSize {
		return "", status.Error(codes.FailedPrecondition, "资料内容校验失败")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// RegisterCommerceAsset 冻结本地私有资料用途与版本；重复注册保持原版本，失败不退回公开用途。
func (s *ResourceServer) RegisterCommerceAsset(ctx context.Context, r *v1.RegisterCommerceAssetRequest) (*v1.RegisterCommerceAssetResponse, error) {
	if e := s.commerceCaller(ctx); e != nil {
		return nil, e
	}
	if r.GetAttachId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "附件ID无效")
	}
	if _, e := s.commerceKey(); e != nil {
		return nil, e
	}

	// 1. 在获取 FOR UPDATE 行锁前完成元数据预读、存储校验与全量摘要计算，避免磁盘 I/O 阻塞行锁。
	var pre model.Attach
	if e := s.svcCtx.DB.WithContext(database.WithSensitiveSQL(ctx)).Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId).Take(&pre).Error; e != nil {
		return nil, status.Error(codes.NotFound, "资料不存在或不可用")
	}
	if pre.Purpose != "" && pre.Purpose != "general" && pre.Purpose != commercePrivate {
		return nil, status.Error(codes.FailedPrecondition, "附件用途不可变")
	}
	if !utf8.ValidString(pre.OriginalName) || utf8.RuneCountInString(pre.OriginalName) > 200 {
		return nil, status.Error(codes.InvalidArgument, "资料名称超限")
	}
	p, preCfg, e := s.localPrivateWithConfigDB(ctx, s.svcCtx.DB, pre)
	if e != nil {
		return nil, commerceError(e)
	}
	if s.testOnObjectDigest != nil {
		s.testOnObjectDigest()
	}
	hash, e := objectDigest(ctx, p, pre)
	if e != nil {
		return nil, commerceError(e)
	}
	if pre.Purpose == commercePrivate {
		preSHA := strings.TrimSpace(pre.ContentSHA256)
		if hash != preSHA || pre.ResourceVersion == "" {
			return nil, status.Error(codes.FailedPrecondition, "资料版本校验失败")
		}
		return &v1.RegisterCommerceAssetResponse{AttachId: pre.ID.Int64(), ResourceVersion: pre.ResourceVersion, DisplayName: pre.OriginalName, ContentSha256: preSHA}, nil
	}

	// 2. 短事务内加 FOR UPDATE 复核元数据未漂移，并做轻量 Stat 校验防止与 DeleteAttaches 产生 TOCTOU 竞态。
	var a model.Attach
	e = s.svcCtx.DB.WithContext(database.WithSensitiveSQL(ctx)).Transaction(func(tx *gorm.DB) error {
		if e := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId).Take(&a).Error; e != nil {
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
		_, txCfg, e := s.resolveAttachmentConfigDB(ctx, tx, a, true)
		if e != nil {
			return e
		}
		if txCfg.Driver != oss.DriverLocal || txCfg.BaseDir == "" || txCfg.BaseDir != preCfg.BaseDir || storageFingerprint(txCfg) != storageFingerprint(preCfg) {
			return status.Error(codes.Aborted, "资料存储已变更，请重试")
		}
		if e := statLocalObject(txCfg, a); e != nil {
			return e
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
		q := tx.Table("blade_attach").Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND purpose IN ('','general')", a.TenantID, a.ID).Updates(map[string]any{"purpose": a.Purpose, "resource_version": a.ResourceVersion, "content_sha256": hash, "link": "", "domain": "", "update_user": jwt.FromClaims(ctx).UserID, "update_time": time.Now().UTC()})
		if q.Error != nil || q.RowsAffected != 1 {
			return status.Error(codes.Aborted, "资料已变更，请重试")
		}
		return nil
	})
	if e != nil {
		return nil, commerceError(e)
	}
	return &v1.RegisterCommerceAssetResponse{AttachId: a.ID.Int64(), ResourceVersion: a.ResourceVersion, DisplayName: a.OriginalName, ContentSha256: a.ContentSHA256}, nil
}

// ValidateCommerceCover 将公开附件标为不可转私有的封面用途，避免同一附件混用。
func (s *ResourceServer) ValidateCommerceCover(ctx context.Context, r *v1.RegisterCommerceAssetRequest) (*v1.RegisterCommerceAssetResponse, error) {
	if e := s.commerceCaller(ctx); e != nil {
		return nil, e
	}
	if r.GetAttachId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "附件ID无效")
	}

	// 1. 事务外完成封面预读与光栅格式校验，避免对象存储读取占用数据库行锁。
	var pre model.Attach
	if e := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId).Take(&pre).Error; e != nil {
		return nil, status.Error(codes.NotFound, "封面不存在")
	}
	if pre.Purpose != "" && pre.Purpose != "general" && pre.Purpose != publicCover {
		return nil, status.Error(codes.PermissionDenied, "私有资料不能用作公开封面")
	}
	if _, _, e := s.readCommerceCover(ctx, s.svcCtx.DB, pre); e != nil {
		return nil, commerceError(e)
	}

	// 2. 短事务加 FOR UPDATE 复核元数据未漂移，并执行轻量 Stat/存在性校验防 DeleteAttaches TOCTOU 竞态。
	var a model.Attach
	e := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if e := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId).Take(&a).Error; e != nil {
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
		q := tx.Table("blade_attach").Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0 AND purpose IN ('','general')", a.TenantID, a.ID).Updates(map[string]any{"purpose": publicCover, "update_user": jwt.FromClaims(ctx).UserID, "update_time": time.Now().UTC()})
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

func commerceSignature(key []byte, a model.Attach, expires int64) string {
	m := hmac.New(sha256.New, key)
	fmt.Fprintf(m, "commerce-private-v1\x00%s\x00%s\x00%s\x00%s\x00%d", a.TenantID, a.Name, a.ResourceVersion, a.ContentSHA256, expires)
	return hex.EncodeToString(m.Sum(nil))
}

func (s *ResourceServer) verifyCommerceSignature(ctx context.Context, a model.Attach, expires int64, signature string) error {
	key, e := s.commerceKey()
	if e != nil {
		return e
	}
	now := time.Now().Unix()
	if signature == "" || expires <= now || expires > now+60 || !hmac.Equal([]byte(signature), []byte(commerceSignature(key, a, expires))) {
		return status.Error(codes.PermissionDenied, "下载链接无效或已过期")
	}
	return nil
}

// SignCommerceAsset 只为Commerce已验证的当前买家签发60秒链接，不返回长期地址。
func (s *ResourceServer) SignCommerceAsset(ctx context.Context, r *v1.SignCommerceAssetRequest) (*v1.SignCommerceAssetResponse, error) {
	if e := s.commerceCaller(ctx); e != nil {
		return nil, e
	}
	if r == nil || r.AttachId <= 0 || r.EntitlementId <= 0 || r.BuyerId != jwt.FromClaims(ctx).UserID || r.Expires != 60 {
		return nil, status.Error(codes.InvalidArgument, "资料签名参数无效")
	}
	key, e := s.commerceKey()
	if e != nil {
		return nil, e
	}
	var a model.Attach
	if e := s.svcCtx.DB.WithContext(database.WithSensitiveSQL(ctx)).Where("tenant_id = ? AND id = ? AND purpose = ? AND resource_version = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), r.AttachId, commercePrivate, r.ResourceVersion).Take(&a).Error; e != nil {
		return nil, status.Error(codes.FailedPrecondition, "资料版本不可用")
	}
	// 复用库内已托管的 content_sha256，避免签名阶段重复全量读盘；读取完整性由 GetFile 阶段校验。
	sha := strings.TrimSpace(a.ContentSHA256)
	if !isValidSHA256Hex(sha) {
		return nil, status.Error(codes.FailedPrecondition, "资料版本不可用")
	}
	a.ContentSHA256 = sha
	if _, e := s.localPrivate(ctx, a); e != nil {
		return nil, e
	}
	expires := time.Now().Unix() + 60
	q := url.Values{"key": {a.Name}, "expires": {strconv.FormatInt(expires, 10)}, "signature": {commerceSignature(key, a, expires)}}
	return &v1.SignCommerceAssetResponse{Url: "/blade-resource/attach/content?" + q.Encode(), ExpiresIn: 60}, nil
}
