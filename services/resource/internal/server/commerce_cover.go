// Package server 提供商城封面专用的 512B 头部光栅图片探测与校验。
package server

import (
	"context"
	"encoding/binary"
	"net/http"
	"path"
	"strings"

	v1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/services/resource/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	publicCover        = "public_cover"
	coverHeadReadBytes = 512
)

func coverHeaderContentType(filename string, head []byte, totalSize int64) (string, error) {
	var expected string
	switch strings.ToLower(path.Ext(strings.TrimSpace(filename))) {
	case ".png":
		expected = "image/png"
	case ".jpg", ".jpeg":
		expected = "image/jpeg"
	case ".webp":
		expected = "image/webp"
	}
	if expected == "" || totalSize <= 0 || totalSize > v1.CommerceCoverMaxBytes || len(head) == 0 || http.DetectContentType(head) != expected {
		return "", status.Error(codes.InvalidArgument, "封面仅支持不超过 2 MB 的 PNG、JPEG 或 WebP 图片")
	}
	if expected == "image/webp" && (len(head) < 20 || totalSize < 20 ||
		uint64(binary.LittleEndian.Uint32(head[4:8]))+8 != uint64(totalSize)) {
		return "", status.Error(codes.InvalidArgument, "WebP 封面内容无效")
	}
	return expected, nil
}

func (s *ResourceServer) validateCommerceCoverHead(ctx context.Context, db *gorm.DB, a model.Attach) (string, error) {
	if a.AttachSize <= 0 || a.AttachSize > v1.CommerceCoverMaxBytes {
		return "", status.Error(codes.FailedPrecondition, "封面不可用")
	}
	provider, err := s.attachmentProviderDB(ctx, db, a)
	if err != nil {
		return "", err
	}
	statter, ok := provider.(oss.ObjectStatter)
	if !ok {
		return "", status.Error(codes.FailedPrecondition, "当前存储驱动不支持封面元数据校验")
	}
	headReader, ok := provider.(oss.ObjectHeadReader)
	if !ok {
		return "", status.Error(codes.FailedPrecondition, "当前存储驱动不支持封面头部校验")
	}
	info, err := statter.StatObject(ctx, a.Name)
	if err != nil {
		return "", status.Error(codes.Unavailable, "封面暂不可用")
	}
	if info.Size <= 0 || info.Size > v1.CommerceCoverMaxBytes || info.Size != a.AttachSize {
		return "", status.Error(codes.FailedPrecondition, "封面内容不可用")
	}
	head, err := headReader.ReadObjectHead(ctx, a.Name, coverHeadReadBytes)
	if err != nil {
		return "", status.Error(codes.Unavailable, "封面暂不可用")
	}
	return coverHeaderContentType(a.OriginalName, head, info.Size)
}
