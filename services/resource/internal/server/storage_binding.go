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
	var bound model.Attach
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		p := s.svcCtx.DefaultProvider
		fingerprint := storageFingerprint(s.svcCtx.Config.OSS)
		if req.StorageConfigId > 0 {
			var cfg model.OssConfig
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.StorageConfigId).First(&cfg).Error; err != nil {
				return status.Error(codes.NotFound, "原存储配置不存在")
			}
			var err error
			p, err = s.providerForConfig(ctx, cfg)
			if err != nil {
				return status.Error(codes.FailedPrecondition, "原存储不可用")
			}
			fingerprint = storageFingerprint(modelStorageConfig(cfg, s.svcCtx.Config.OSS))
		}
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.Id).First(&bound).Error; err != nil {
			return status.Error(codes.NotFound, "附件不存在")
		}
		if bound.StorageFingerprint != "" {
			return status.Error(codes.FailedPrecondition, "附件已有存储归属，禁止重新绑定")
		}
		if p == nil {
			return status.Error(codes.FailedPrecondition, "原存储不可用")
		}
		reader, err := p.GetObject(ctx, bound.Name)
		if err != nil {
			return status.Error(codes.FailedPrecondition, "指定原存储中没有可读取的附件对象")
		}
		defer reader.Close()
		length, err := io.Copy(io.Discard, io.LimitReader(reader, oss.DefaultMaxFileSize+1))
		if err != nil || length != bound.AttachSize || length > oss.DefaultMaxFileSize {
			return status.Error(codes.FailedPrecondition, "对象大小与附件记录不符，不能绑定")
		}
		result := tx.Model(&model.Attach{}).Where("tenant_id = ? AND id = ? AND storage_fingerprint = '' AND is_deleted = 0", tenant.FromTenant(ctx), bound.ID).
			Updates(map[string]any{"storage_config_id": req.StorageConfigId, "storage_fingerprint": fingerprint})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return status.Error(codes.Aborted, "附件归属已被其他管理员更新")
		}
		bound.StorageConfigID, bound.StorageFingerprint = snowflake.ID(req.StorageConfigId), fingerprint
		return nil
	})
	if err != nil {
		return nil, storageMutationError(ctx, err)
	}
	return &resourcev1.BindAttachmentStorageResponse{Attach: toProtoAttach(bound)}, nil
}
