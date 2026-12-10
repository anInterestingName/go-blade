// Package server 提供 OSS 配置约束和可重试的附件逐项删除。
package server

import (
	"context"
	"errors"
	"strings"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/resource/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func maskedSecret(v string) string {
	if v == "" {
		return ""
	}
	return "******"
}

func attachmentStorageState(a model.Attach) string {
	if a.StorageFingerprint == "" {
		return "unbound"
	}
	if a.StorageConfigID == 0 {
		return "default"
	}
	return "config"
}

func storageIDs(ids []int64) ([]int64, error) {
	if len(ids) == 0 || len(ids) > 100 {
		return nil, status.Error(codes.InvalidArgument, "每次须选择1至100条记录")
	}
	seen := make(map[int64]bool)
	result := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "记录ID必须为正整数")
		}
		if !seen[id] {
			result = append(result, id)
			seen[id] = true
		}
	}
	return result, nil
}

// DeleteAttaches 按原存储先删除对象，再软删元数据；失败逐项反馈并保留重试入口。
func (s *ResourceServer) DeleteAttaches(ctx context.Context, req *resourcev1.DeleteAttachesRequest) (*resourcev1.DeleteAttachesResponse, error) {
	ids, err := storageIDs(req.GetIds())
	if err != nil {
		return nil, err
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "附件元数据不可用")
	}
	out := &resourcev1.DeleteAttachesResponse{Results: make([]*resourcev1.AttachDeleteResult, 0, len(ids))}
	for _, id := range ids {
		r := &resourcev1.AttachDeleteResult{Id: id}
		// 1. 无锁读取附件记录并解析原存储驱动
		var row model.Attach
		readErr := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ?", tenant.FromTenant(ctx), id).First(&row).Error
		switch {
		case errors.Is(readErr, gorm.ErrRecordNotFound):
			r.State, r.Message = "not_found", "记录不存在或不属于当前租户"
		case readErr != nil:
			r.State, r.Message = "metadata_failed", "元数据查询失败，请重试"
		case row.IsDeleted != 0:
			r.State, r.Message = "already_deleted", "附件已删除"
		case row.Purpose == commercePrivate:
			r.State, r.Message = "retained", "商城私有资料必须保留，不能删除"
		default:
			provider, pErr := s.attachmentProvider(ctx, row)
			if pErr != nil {
				r.State, r.Message = "storage_unavailable", "原存储不可用或归属待核对，元数据已保留"
				break
			}
			// 2. 事务外执行对象存储删除 I/O
			if pErr = provider.DeleteObject(ctx, row.Name); pErr != nil {
				logger.Component("resource.storage").Error(ctx, "delete attach object failed",
					logger.Event("resource.attach.delete_object.failed"),
					logger.Int64("attach_id", id),
					logger.Err(pErr),
				)
				r.State, r.Message = "object_failed", "对象删除失败，元数据已保留，可重试"
				break
			}
			// 3. 短事务加 FOR UPDATE 核验指纹与状态并软删元数据
			transactionErr := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				var current model.Attach
				err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ?", tenant.FromTenant(ctx), id).First(&current).Error
				switch {
				case errors.Is(err, gorm.ErrRecordNotFound):
					r.State, r.Message = "not_found", "记录不存在或不属于当前租户"
				case err != nil:
					r.State, r.Message = "metadata_failed", "元数据查询失败，请重试"
				case current.IsDeleted != 0:
					r.State, r.Message = "already_deleted", "附件已删除"
				case current.Purpose == commercePrivate:
					r.State, r.Message = "retained", "商城私有资料必须保留，不能删除"
				case current.StorageConfigID != row.StorageConfigID || current.StorageFingerprint != row.StorageFingerprint || current.Name != row.Name:
					r.State, r.Message = "metadata_failed", "附件归属或状态已变更，请重试"
				default:
					updated := tx.Model(&model.Attach{}).Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND purpose <> ?", tenant.FromTenant(ctx), id, commercePrivate).Update("is_deleted", 1)
					if updated.Error != nil {
						r.State, r.Message = "metadata_failed", "对象已删除，元数据更新失败，请重试以完成清理"
					} else if updated.RowsAffected == 0 {
						r.State, r.Message = "already_deleted", "附件已删除"
					} else {
						r.State, r.Message = "deleted", "对象及元数据已删除"
					}
				}
				return nil
			})
			if transactionErr != nil {
				r.State, r.Message = "metadata_failed", "元数据事务失败，请重试"
			} else if r.State == "deleted" {
				out.Affected++
			}
		}
		out.Results = append(out.Results, r)
	}
	return out, nil
}

// SaveOssConfig 保存配置，空密钥或掩码保留原值；启用状态仅通过 EnableOssConfig 修改。
func (s *ResourceServer) SaveOssConfig(ctx context.Context, req *resourcev1.SaveOssConfigRequest) (*resourcev1.SaveOssConfigResponse, error) {
	if req == nil || strings.TrimSpace(req.OssCode) == "" {
		return nil, status.Error(codes.InvalidArgument, "资源编号不能为空")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "存储配置数据库不可用")
	}
	if req.Status != 0 && req.Status != 1 {
		return nil, status.Error(codes.InvalidArgument, "请通过启用操作切换存储")
	}

	if req.UsePathStyle != nil && *req.UsePathStyle != 0 && *req.UsePathStyle != 1 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "use_path_style 仅支持 0 或 1", "use_path_style must be 0 or 1"))
	}

	const minDirectMaxFileSize int64 = 1024 * 1024
	if req.MaxFileSize != 0 && (req.MaxFileSize < minDirectMaxFileSize || req.MaxFileSize > oss.MaxDirectMaxFileSize) {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "直传单文件上限须为 0 或 1 MiB 至 500 MiB", "max_file_size must be 0 or between 1 MiB and 500 MiB"))
	}

	publicEndpoint := strings.TrimSpace(req.PublicEndpoint)
	if publicEndpoint != "" {
		parsedPublic, err := oss.ValidatePublicEndpoint(publicEndpoint)
		if err != nil {
			return nil, xerr.ToGrpcError(err)
		}
		publicEndpoint = strings.TrimRight(parsedPublic.String(), "/")
	}

	var preExisting model.OssConfig
	if req.Id > 0 {
		if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.Id).First(&preExisting).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, status.Error(codes.NotFound, "OSS 配置不存在")
			}
			return nil, status.Error(codes.Internal, "存储配置读取失败")
		}
	}
	usePathStyle := 1
	if req.UsePathStyle != nil {
		usePathStyle = int(*req.UsePathStyle)
	} else if req.Id > 0 {
		usePathStyle = preExisting.UsePathStyle
	}
	entity := model.OssConfig{ID: preExisting.ID, TenantID: tenant.FromTenant(ctx), Category: normalizeDriver(req.Category),
		OssCode: strings.TrimSpace(req.OssCode), Endpoint: strings.TrimRight(strings.TrimSpace(req.Endpoint), "/"),
		PublicEndpoint: publicEndpoint, UsePathStyle: usePathStyle, MaxFileSize: req.MaxFileSize,
		AccessKey: strings.TrimSpace(req.AccessKey), SecretKey: crypto.EncryptedString(strings.TrimSpace(req.SecretKey)),
		BucketName: strings.TrimSpace(req.BucketName), Region: strings.TrimSpace(req.Region), BaseDir: strings.TrimSpace(req.BaseDir),
		Remark: strings.TrimSpace(req.Remark), Status: 1}
	if entity.BucketName == "" {
		entity.BucketName = oss.DefaultBucketName
	}
	if entity.Region == "" {
		entity.Region = oss.DefaultRegion
	}
	if req.Id > 0 && (entity.SecretKey == "" || entity.SecretKey == "******") {
		entity.SecretKey = preExisting.SecretKey
	}
	if req.Id <= 0 && entity.SecretKey == "******" {
		return nil, status.Error(codes.InvalidArgument, "新增配置不能使用密钥掩码")
	}
	// 在获取行锁前完成 DNS 解析与存储端点校验，避免慢网络阻塞并发存储配置事务。
	if err := validateStorage(ctx, entity, s.svcCtx.Config.OSS); err != nil {
		return nil, err
	}

	var saved model.OssConfig
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing model.OssConfig
		if req.Id > 0 {
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.Id).First(&existing).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return status.Error(codes.NotFound, "OSS 配置不存在")
				}
				return status.Error(codes.Internal, "存储配置读取失败")
			}
			// 复核预读的配置指纹与凭据未在事务外校验期间发生并发漂移。
			if existing.Category != preExisting.Category ||
				existing.OssCode != preExisting.OssCode ||
				existing.Endpoint != preExisting.Endpoint ||
				existing.PublicEndpoint != preExisting.PublicEndpoint ||
				existing.UsePathStyle != preExisting.UsePathStyle ||
				existing.MaxFileSize != preExisting.MaxFileSize ||
				existing.AccessKey != preExisting.AccessKey ||
				existing.SecretKey != preExisting.SecretKey ||
				existing.BucketName != preExisting.BucketName ||
				existing.Region != preExisting.Region ||
				existing.BaseDir != preExisting.BaseDir {
				return status.Error(codes.Aborted, "存储配置已并发变更，请刷新后重试")
			}
		}
		var count int64
		if err := tx.Model(&model.OssConfig{}).Where("tenant_id = ? AND oss_code = ? AND id <> ? AND is_deleted = 0", entity.TenantID, entity.OssCode, entity.ID).Count(&count).Error; err != nil {
			return err
		}
		if count > 0 {
			return status.Error(codes.InvalidArgument, "当前租户下已存在相同的资源编号")
		}
		if req.Id <= 0 {
			entity.ID = snowflake.NextID()
			wantUsePathStyle := entity.UsePathStyle
			if err := tx.Create(&entity).Error; err != nil {
				return err
			}
			// GORM Create 对带 default:1 标签的零值字段会跳过写入并通过 RETURNING 回填为 1，需在创建前记录期望值并显式落盘 0。
			if wantUsePathStyle == 0 {
				if err := tx.Model(&model.OssConfig{}).
					Where("tenant_id = ? AND id = ?", entity.TenantID, entity.ID).
					UpdateColumn("use_path_style", 0).Error; err != nil {
					return err
				}
				entity.UsePathStyle = 0
			}
		} else {
			if err := tx.Model(&model.Attach{}).Where("tenant_id = ? AND (storage_config_id = ? OR storage_fingerprint = '') AND is_deleted = 0", entity.TenantID, entity.ID).Count(&count).Error; err != nil {
				return err
			}
			if count > 0 && storageFingerprint(modelStorageConfig(existing, s.svcCtx.Config.OSS)) != storageFingerprint(modelStorageConfig(entity, s.svcCtx.Config.OSS)) {
				return status.Error(codes.FailedPrecondition, "配置仍被附件引用，不能修改原存储位置；请新建配置后切换")
			}
			if count > 0 && entity.Category == oss.DriverMemory && (entity.AccessKey != existing.AccessKey || entity.SecretKey != existing.SecretKey) {
				return status.Error(codes.FailedPrecondition, "内存存储仍有附件或归属待核对，不能更换密钥并重建实例")
			}
			// 保留原审计字段和启用状态，避免提交表单绕过排他启用。
			existing.Category, existing.OssCode, existing.Endpoint = entity.Category, entity.OssCode, entity.Endpoint
			existing.PublicEndpoint, existing.UsePathStyle, existing.MaxFileSize = entity.PublicEndpoint, entity.UsePathStyle, entity.MaxFileSize
			existing.AccessKey, existing.SecretKey = entity.AccessKey, entity.SecretKey
			existing.BucketName, existing.Region, existing.BaseDir = entity.BucketName, entity.Region, entity.BaseDir
			existing.Remark = entity.Remark
			if err := tx.Save(&existing).Error; err != nil {
				return err
			}
			entity = existing
		}
		saved = entity
		return nil
	})
	if err != nil {
		return nil, storageMutationError(ctx, err)
	}
	s.svcCtx.InvalidateTenantProvider(tenant.FromTenant(ctx))
	return &resourcev1.SaveOssConfigResponse{Id: saved.ID.Int64()}, nil
}

func storageMutationError(ctx context.Context, err error) error {
	if status.Code(err) != codes.Unknown {
		return err
	}
	logger.Component("resource.storage").Error(ctx, "storage mutation failed",
		logger.Event("resource.storage.mutation.failed"),
		logger.Err(err),
	)
	return status.Error(codes.Aborted, "存储配置更新失败或并发冲突，请刷新后重试")
}

// DeleteOssConfigs 原子拒绝删除当前启用或仍被附件引用的配置。
func (s *ResourceServer) DeleteOssConfigs(ctx context.Context, req *resourcev1.DeleteOssConfigsRequest) (*resourcev1.DeleteOssConfigsResponse, error) {
	ids, err := storageIDs(req.GetIds())
	if err != nil {
		return nil, err
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "存储配置数据库不可用")
	}
	var affected int64
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []model.OssConfig
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id IN ? AND is_deleted = 0", tenant.FromTenant(ctx), ids).Order("id").Find(&rows).Error; err != nil {
			return err
		}
		for _, r := range rows {
			if r.Status == 2 {
				return status.Error(codes.FailedPrecondition, "当前启用配置不可删除，请先切换")
			}
			var count int64
			if err := tx.Model(&model.Attach{}).Where("tenant_id = ? AND (storage_config_id = ? OR storage_fingerprint = '') AND is_deleted = 0", tenant.FromTenant(ctx), r.ID).Count(&count).Error; err != nil {
				return err
			}
			if count > 0 {
				return status.Error(codes.FailedPrecondition, "配置仍被附件引用或租户存在待核对归属的附件，不可删除")
			}
		}
		result := tx.Model(&model.OssConfig{}).Where("tenant_id = ? AND id IN ? AND is_deleted = 0", tenant.FromTenant(ctx), ids).Update("is_deleted", 1)
		affected = result.RowsAffected
		return result.Error
	})
	if err != nil {
		return nil, storageMutationError(ctx, err)
	}
	s.svcCtx.InvalidateTenantProvider(tenant.FromTenant(ctx))
	return &resourcev1.DeleteOssConfigsResponse{Affected: affected}, nil
}

// EnableOssConfig 先验证配置，再通过事务与唯一约束实现租户内排他启用。
func (s *ResourceServer) EnableOssConfig(ctx context.Context, req *resourcev1.EnableOssConfigRequest) (*resourcev1.EnableOssConfigResponse, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "请选择配置")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "存储配置数据库不可用")
	}
	var preTarget model.OssConfig
	if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.Id).First(&preTarget).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "OSS 配置不存在")
		}
		return nil, storageMutationError(ctx, err)
	}
	if err := validateStorage(ctx, preTarget, s.svcCtx.Config.OSS); err != nil {
		return nil, storageMutationError(ctx, err)
	}
	if _, err := s.providerForConfig(ctx, preTarget); err != nil {
		return nil, status.Error(codes.InvalidArgument, "存储驱动初始化失败，请核对配置")
	}
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []model.OssConfig
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND is_deleted = 0", tenant.FromTenant(ctx)).Order("id").Find(&rows).Error; err != nil {
			return err
		}
		var target *model.OssConfig
		for i := range rows {
			if rows[i].ID.Int64() == req.Id {
				target = &rows[i]
			}
		}
		if target == nil {
			return status.Error(codes.NotFound, "OSS 配置不存在")
		}
		if target.Category != preTarget.Category ||
			target.OssCode != preTarget.OssCode ||
			target.Endpoint != preTarget.Endpoint ||
			target.PublicEndpoint != preTarget.PublicEndpoint ||
			target.UsePathStyle != preTarget.UsePathStyle ||
			target.MaxFileSize != preTarget.MaxFileSize ||
			target.AccessKey != preTarget.AccessKey ||
			target.SecretKey != preTarget.SecretKey ||
			target.BucketName != preTarget.BucketName ||
			target.Region != preTarget.Region ||
			target.BaseDir != preTarget.BaseDir {
			return status.Error(codes.Aborted, "存储配置已并发变更，请刷新后重试")
		}
		if err := tx.Model(&model.OssConfig{}).Where("tenant_id = ? AND is_deleted = 0", tenant.FromTenant(ctx)).Updates(map[string]any{"status": 1, "active_tenant": nil}).Error; err != nil {
			return err
		}
		return tx.Model(&model.OssConfig{}).Where("tenant_id = ? AND id = ?", tenant.FromTenant(ctx), target.ID).Updates(map[string]any{"status": 2, "active_tenant": tenant.FromTenant(ctx)}).Error
	})
	if err != nil {
		return nil, storageMutationError(ctx, err)
	}
	s.svcCtx.InvalidateTenantProvider(tenant.FromTenant(ctx))
	return &resourcev1.EnableOssConfigResponse{Success: true}, nil
}
