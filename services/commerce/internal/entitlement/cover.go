// Package entitlement 转发商城封面读写到资源服务。
package entitlement

import (
	"context"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	rv1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var coverLogger = logger.Component("commerce.entitlement.cover")

type coverResource interface {
	PutCommerceCover(context.Context, *rv1.PutCommerceCoverRequest, ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error)
	GetCommerceCover(context.Context, *rv1.RegisterCommerceAssetRequest, ...grpc.CallOption) (*rv1.GetCommerceCoverResponse, error)
}

// UploadCover 上传并返回冻结封面的公开读取路径。
func (e Service) UploadCover(ctx context.Context, r *v1.UploadProductCoverRequest) (*v1.ProductCover, error) {
	if len(r.GetContent()) == 0 || len(r.GetContent()) > rv1.CommerceCoverMaxBytes {
		return nil, domain.Invalid()
	}
	resource, ok := e.Resource.(coverResource)
	if !ok {
		coverLogger.Error(ctx, "commerce cover unavailable: resource client not configured",
			logger.Event("commerce.cover.unavailable"),
			logger.String("operation", "upload"),
		)
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result, err := resource.PutCommerceCover(call, &rv1.PutCommerceCoverRequest{Filename: r.GetFilename(), Content: r.GetContent()}, rpc.WithoutRetry())
	if status.Code(err) == codes.InvalidArgument {
		return nil, domain.Invalid()
	}
	if err != nil || result.GetAttachId() <= 0 {
		coverLogger.Error(ctx, "commerce cover upload failed",
			logger.Event("commerce.cover.upload.failed"),
			logger.String(logger.FieldGRPCCode, status.Code(err).String()),
			logger.Int64("attach_id", result.GetAttachId()),
			logger.Err(err),
		)
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	id := snowflake.ID(result.GetAttachId())
	return &v1.ProductCover{AttachId: id.String(), CoverUrl: catalog.CoverURL(id)}, nil
}

// GetCover 读取当前租户的冻结封面内容。
func (e Service) GetCover(ctx context.Context, r *v1.IDRequest) (*v1.ShopCover, error) {
	id, err := domain.ID(r.GetId())
	if err != nil {
		return nil, err
	}
	resource, ok := e.Resource.(coverResource)
	if !ok {
		coverLogger.Error(ctx, "commerce cover unavailable: resource client not configured",
			logger.Event("commerce.cover.unavailable"),
			logger.String("operation", "read"),
			logger.String("attach_id", id.String()),
		)
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result, err := resource.GetCommerceCover(call, &rv1.RegisterCommerceAssetRequest{AttachId: id.Int64()})
	if status.Code(err) == codes.NotFound {
		return nil, domain.Fail(xerr.CommerceNotFound)
	}
	if err != nil || len(result.GetContent()) == 0 || len(result.GetContent()) > rv1.CommerceCoverMaxBytes {
		coverLogger.Error(ctx, "commerce cover read failed",
			logger.Event("commerce.cover.read.failed"),
			logger.String("attach_id", id.String()),
			logger.String(logger.FieldGRPCCode, status.Code(err).String()),
			logger.Int("size", len(result.GetContent())),
			logger.Err(err),
		)
		return nil, domain.Fail(xerr.CommerceFileUnavailable)
	}
	return &v1.ShopCover{ContentType: result.GetContentType(), Content: result.GetContent()}, nil
}
