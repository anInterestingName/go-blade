// Package server 提供商城封面专用的有界光栅图片读取和上传。
package server

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"path"
	"strings"

	v1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/resource/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const publicCover = "public_cover"

func coverContentType(filename string, content []byte) (string, error) {
	var expected string
	switch strings.ToLower(path.Ext(filename)) {
	case ".png":
		expected = "image/png"
	case ".jpg", ".jpeg":
		expected = "image/jpeg"
	case ".webp":
		expected = "image/webp"
	}
	if expected == "" || len(content) == 0 || len(content) > v1.CommerceCoverMaxBytes || http.DetectContentType(content) != expected {
		return "", status.Error(codes.InvalidArgument, "封面仅支持不超过 2 MB 的 PNG、JPEG 或 WebP 图片")
	}
	if expected == "image/webp" && (len(content) < 20 ||
		uint64(binary.LittleEndian.Uint32(content[4:8]))+8 != uint64(len(content))) {
		return "", status.Error(codes.InvalidArgument, "WebP 封面内容无效")
	}
	return expected, nil
}

func (s *ResourceServer) readCommerceCover(ctx context.Context, db *gorm.DB, a model.Attach) ([]byte, string, error) {
	if a.AttachSize <= 0 || a.AttachSize > v1.CommerceCoverMaxBytes {
		return nil, "", status.Error(codes.FailedPrecondition, "封面不可用")
	}
	provider, err := s.attachmentProviderDB(ctx, db, a)
	if err != nil {
		return nil, "", err
	}
	reader, err := provider.GetObject(ctx, a.Name)
	if err != nil {
		return nil, "", status.Error(codes.Unavailable, "封面暂不可用")
	}
	defer reader.Close()
	sizeHint, statSize, hasStat := inspectReaderSize(reader, a.AttachSize)
	if hasStat && statSize != a.AttachSize {
		return nil, "", status.Error(codes.FailedPrecondition, "封面内容不可用")
	}
	content, err := readBoundedWithHint(reader, v1.CommerceCoverMaxBytes, sizeHint, hasStat)
	if err != nil || int64(len(content)) != a.AttachSize {
		return nil, "", status.Error(codes.FailedPrecondition, "封面内容不可用")
	}
	contentType, err := coverContentType(a.OriginalName, content)
	return content, contentType, err
}

// PutCommerceCover 将通过魔数校验的图片直接登记为冻结封面。
func (s *ResourceServer) PutCommerceCover(ctx context.Context, r *v1.PutCommerceCoverRequest) (*v1.RegisterCommerceAssetResponse, error) {
	if err := s.commerceCaller(ctx); err != nil {
		return nil, err
	}
	filename := strings.TrimSpace(r.GetFilename())
	contentType, err := coverContentType(filename, r.GetContent())
	if err != nil {
		return nil, err
	}
	result, err := s.putFile(ctx, &v1.PutFileRequest{
		OriginalFilename: filename, Content: r.GetContent(), ContentType: contentType,
	}, publicCover)
	if err != nil {
		if status.Code(err) == codes.InvalidArgument {
			return nil, status.Error(codes.InvalidArgument, "封面文件不可用")
		}
		return nil, status.Error(codes.Unavailable, "封面暂不可用")
	}
	return &v1.RegisterCommerceAssetResponse{AttachId: result.GetAttach().GetId()}, nil
}

// GetCommerceCover 仅在当前租户的有效附件中读取并复核冻结封面。
func (s *ResourceServer) GetCommerceCover(ctx context.Context, r *v1.RegisterCommerceAssetRequest) (*v1.GetCommerceCoverResponse, error) {
	if err := s.commerceCaller(ctx); err != nil {
		return nil, err
	}
	if r.GetAttachId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "封面 ID 无效")
	}
	var a model.Attach
	err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND purpose = ? AND status = 1 AND is_deleted = 0",
		tenant.FromTenant(ctx), r.GetAttachId(), publicCover).Take(&a).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "封面不存在")
	}
	if err != nil {
		return nil, commerceError(err)
	}
	content, contentType, err := s.readCommerceCover(ctx, s.svcCtx.DB, a)
	if err != nil {
		if status.Code(err) == codes.InvalidArgument || status.Code(err) == codes.FailedPrecondition {
			return nil, status.Error(codes.NotFound, "封面不存在")
		}
		return nil, commerceError(err)
	}
	return &v1.GetCommerceCoverResponse{ContentType: contentType, Content: content}, nil
}
