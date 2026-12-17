// Package server 为无法自动推断原存储的历史附件提供显式核对入口。
package server

import (
	"context"
	"io"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/resource/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// BindAttachmentStorage 一次性绑定经管理员核对的原存储，拒绝修改已有归属或绑定不匹配对象。
func (s *ResourceServer) BindAttachmentStorage(ctx context.Context, req *resourcev1.BindAttachmentStorageRequest) (*resourcev1.BindAttachmentStorageResponse, error) {
	if req.GetId() <= 0 || req.GetStorageConfigId() < 0 {
		return nil, status.Error(codes.InvalidArgument, "附件或原存储配置ID无效")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "附件元数据不可用")
	}
	// 1. 无锁读取目标存储配置与附件记录
	p := s.svcCtx.DefaultProvider
	fingerprint := storageFingerprint(s.svcCtx.Config.OSS)
	if req.StorageConfigId > 0 {
		var cfg model.OssConfig
		if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.StorageConfigId).First(&cfg).Error; err != nil {
			return nil, status.Error(codes.NotFound, "原存储配置不存在")
		}
		var err error
		p, err = s.providerForConfig(ctx, cfg)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "原存储不可用")
		}
		fingerprint = storageFingerprint(modelStorageConfig(cfg, s.svcCtx.Config.OSS))
	}
	var bound model.Attach
	if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.Id).First(&bound).Error; err != nil {
		return nil, status.Error(codes.NotFound, "附件不存在")
	}
	if bound.StorageFingerprint != "" {
		return nil, status.Error(codes.FailedPrecondition, "附件已有存储归属，禁止重新绑定")
	}
	if p == nil {
		return nil, status.Error(codes.FailedPrecondition, "原存储不可用")
	}

	// 2. 事务外执行对象存储元数据或大小核验（优先 StatObject 避免全量拉取）
	var length int64
	if statter, ok := p.(oss.ObjectStatter); ok {
		info, statErr := statter.StatObject(ctx, bound.Name)
		if statErr != nil {
			return nil, status.Error(codes.FailedPrecondition, "指定原存储中没有可读取的附件对象")
		}
		length = info.Size
	} else {
		reader, err := p.GetObject(ctx, bound.Name)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "指定原存储中没有可读取的附件对象")
		}
		var copyErr error
		length, copyErr = io.Copy(io.Discard, io.LimitReader(reader, oss.MaxDirectMaxFileSize+1))
		_ = reader.Close()
		if copyErr != nil {
			return nil, status.Error(codes.FailedPrecondition, "对象大小与附件记录不符，不能绑定")
		}
	}
	if length < 0 || length != bound.AttachSize {
		return nil, status.Error(codes.FailedPrecondition, "对象大小与附件记录不符，不能绑定")
	}

	// 3. 短事务加 FOR SHARE 核验存储配置指纹，加 FOR UPDATE 核验附件状态并更新归属
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if req.StorageConfigId > 0 {
			var cfg model.OssConfig
			if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.StorageConfigId).First(&cfg).Error; err != nil {
				return status.Error(codes.NotFound, "原存储配置不存在")
			}
			if storageFingerprint(modelStorageConfig(cfg, s.svcCtx.Config.OSS)) != fingerprint {
				return status.Error(codes.Aborted, "原存储配置已变更，请重试")
			}
		} else if s.svcCtx.DefaultProvider == nil || storageFingerprint(s.svcCtx.Config.OSS) != fingerprint {
			return status.Error(codes.Aborted, "默认存储配置已变更，请重试")
		}

		var current model.Attach
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.Id).First(&current).Error; err != nil {
			return status.Error(codes.NotFound, "附件不存在")
		}
		if current.StorageFingerprint != "" {
			return status.Error(codes.FailedPrecondition, "附件已有存储归属，禁止重新绑定")
		}
		if current.Name != bound.Name || current.AttachSize != bound.AttachSize {
			return status.Error(codes.Aborted, "附件信息已变更，请重试")
		}

		result := tx.Model(&model.Attach{}).Where("tenant_id = ? AND id = ? AND storage_fingerprint = '' AND is_deleted = 0", tenant.FromTenant(ctx), current.ID).
			Updates(map[string]any{"storage_config_id": req.StorageConfigId, "storage_fingerprint": fingerprint})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return status.Error(codes.Aborted, "附件归属已被其他管理员更新")
		}
		bound = current
		bound.StorageConfigID, bound.StorageFingerprint = snowflake.ID(req.StorageConfigId), fingerprint
		return nil
	})
	if err != nil {
		return nil, storageMutationError(ctx, err)
	}
	return &resourcev1.BindAttachmentStorageResponse{Attach: toProtoAttach(bound)}, nil
}
