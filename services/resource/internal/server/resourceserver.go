// Package server 实现 ResourceService gRPC 服务契约。
package server

import (
	"context"
	"fmt"
	"mime"
	"net/http"
	"strings"
	"time"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ResourceServer 实现 resourcev1.ResourceServiceServer 接口契约。
type ResourceServer struct {
	resourcev1.UnimplementedResourceServiceServer
	svcCtx             *svc.ServiceContext
	testOnObjectDigest func()
}

// NewResourceServer 构造 ResourceServer 实例。
func NewResourceServer(svcCtx *svc.ServiceContext) *ResourceServer {
	return &ResourceServer{
		svcCtx: svcCtx,
	}
}

// GetPresignedURL 生成当前租户隔离对象的预签名上传（PUT）或下载（GET）直链。
func (s *ResourceServer) GetPresignedURL(ctx context.Context, req *resourcev1.GetPresignedURLRequest) (*resourcev1.GetPresignedURLResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "请求参数不能为空", "Request parameters are required"))
	}

	method := strings.ToUpper(strings.TrimSpace(req.GetMethod()))
	if method == "" {
		if strings.TrimSpace(req.GetObjectKey()) != "" || req.GetAttachId() > 0 {
			method = http.MethodGet
		} else {
			method = http.MethodPut
		}
	}

	expires := oss.DefaultPresignExpires
	if expSec := req.GetExpires(); expSec != 0 {
		if expSec < 1 || expSec > oss.MaxPresignExpiresSeconds {
			return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "预签名有效期必须在 1 至 604800 秒之间", "Presigned URL expiration must be between 1 and 604800 seconds"))
		}
		expires = time.Duration(expSec) * time.Second
	}

	switch method {
	case http.MethodPut:
		if req.GetObjectKey() != "" || req.GetAttachId() > 0 {
			return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "直传不允许覆盖既有对象", "Direct upload cannot overwrite an existing object"))
		}
		filename := strings.TrimSpace(req.GetFilename())
		if filename == "" {
			return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "缺少 filename 参数", "The filename parameter is required"))
		}
		provider, _, cfg, err := s.uploadStorageWithConfig(ctx, s.svcCtx.DB, "")
		if err != nil {
			return nil, err
		}
		if _, ok := provider.(oss.DirectPresigner); !ok {
			return nil, status.Error(codes.FailedPrecondition, i18n.Text(ctx,
				"当前租户尚未启用支持预签名直传的 S3/MinIO 对象存储，请先在「对象存储」配置并启用",
				"Current tenant does not have an active S3/MinIO storage supporting presigned uploads",
			))
		}
		objectKey, uploadURL, pErr := provider.PresignedPutURL(ctx, filename, expires)
		if pErr != nil {
			return nil, xerr.ToGrpcError(pErr)
		}
		return &resourcev1.GetPresignedURLResponse{
			ObjectKey:     objectKey,
			Url:           uploadURL,
			Method:        http.MethodPut,
			Expires:       int64(expires.Seconds()),
			Direct:        true,
			StorageDriver: normalizeDriver(cfg.Driver),
		}, nil

	case http.MethodGet:
		if req.GetAttachId() < 0 {
			return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "附件 ID 无效", "Invalid attachment ID"))
		}
		objectKey := strings.TrimSpace(req.GetObjectKey())
		if req.GetAttachId() == 0 && objectKey == "" {
			return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "缺少 attach_id 或 object_key 参数", "The attach_id or object_key parameter is required"))
		}
		disposition := strings.ToLower(strings.TrimSpace(req.GetDisposition()))
		if disposition != "" && disposition != "attachment" && disposition != "inline" {
			return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "disposition 仅支持 attachment 或 inline", "disposition must be attachment or inline"))
		}

		attach, aErr := s.findAttachmentForPresign(ctx, req.GetAttachId(), objectKey)
		if aErr != nil {
			return nil, aErr
		}
		if attach.Purpose == commercePrivate {
			return nil, status.Error(codes.PermissionDenied, fmt.Sprintf("BIZ_ERR:%d:%s",
				xerr.ResourceAttachPurposeImmutable,
				i18n.Text(ctx, "私有资料须通过购买权益下载", "A purchase entitlement is required to download this private file"),
			))
		}
		if attach.Status != 1 {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.ResourceAttachDisabled, xerr.MapErrMsgCtx(ctx, xerr.ResourceAttachDisabled)))
		}
		provider, cfg, aErr := s.attachmentProviderConfigDB(ctx, s.svcCtx.DB, attach)
		if aErr != nil {
			return nil, aErr
		}
		dp, ok := provider.(oss.DirectPresigner)
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, i18n.Text(ctx,
				"当前存储驱动不支持 S3/MinIO 预签名直链",
				"Current storage driver does not support S3/MinIO presigned URLs",
			))
		}
		safeCT := normalizePresignResponseContentType(attach.ContentType)
		opts := oss.PresignGetOptions{
			ResponseContentType: safeCT,
		}
		if disposition == "attachment" {
			opts.ResponseContentDisposition = formatAttachmentContentDisposition(attach.OriginalName)
		} else if disposition == "inline" {
			if isSafeInlineContentType(safeCT) {
				opts.ResponseContentDisposition = "inline"
			} else {
				opts.ResponseContentDisposition = formatAttachmentContentDisposition(attach.OriginalName)
			}
		}
		downloadURL, pErr := dp.PresignedGetURLWithOptions(ctx, attach.Name, expires, opts)
		if pErr != nil {
			return nil, xerr.ToGrpcError(pErr)
		}
		return &resourcev1.GetPresignedURLResponse{
			ObjectKey:     attach.Name,
			Url:           downloadURL,
			Method:        http.MethodGet,
			Expires:       int64(expires.Seconds()),
			Direct:        true,
			StorageDriver: normalizeDriver(cfg.Driver),
		}, nil

	default:
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "method 仅支持 PUT 或 GET", "The method must be PUT or GET"))
	}
}

// ListAttaches 分页查询当前租户下的附件元数据列表。
func (s *ResourceServer) ListAttaches(ctx context.Context, req *resourcev1.ListAttachesRequest) (*resourcev1.ListAttachesResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "resource database not initialized")
	}

	var reqCurrent, reqSize int64
	if req != nil {
		reqCurrent, reqSize = req.Current, req.Size
	}
	current, size := database.NormalizePage(reqCurrent, reqSize, 10, 100)

	db := s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).
		Where("tenant_id = ? AND is_deleted = 0 AND purpose <> ?", tenant.FromTenant(ctx), commercePrivate)
	if req != nil {
		if orig := strings.TrimSpace(req.GetOriginalName()); orig != "" {
			pattern := "%" + orig + "%"
			db = db.Where("(original_name LIKE ? OR remark LIKE ?)", pattern, pattern)
		}
		if ext := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(req.GetExtension())), "."); ext != "" {
			db = db.Where("extension = ?", ext)
		}
		if st := req.GetStatus(); st != 0 {
			if st != 1 && st != 2 {
				return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "状态筛选仅支持 0、1 或 2", "Status filter must be 0, 1, or 2"))
			}
			db = db.Where("status = ?", st)
		}
		if storageState := strings.ToLower(strings.TrimSpace(req.GetStorageState())); storageState != "" {
			switch storageState {
			case "unbound":
				db = db.Where("storage_fingerprint = ''")
			case "default":
				db = db.Where("storage_fingerprint <> '' AND storage_config_id = 0")
			case "config":
				db = db.Where("storage_fingerprint <> '' AND storage_config_id > 0")
			default:
				return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "存储归属状态仅支持 config、default 或 unbound", "storage_state must be config, default, or unbound"))
			}
		}
	}

	var total int64
	if err := db.Count(&total).Error; err != nil {
		logger.Component("resource.server").Error(ctx, "count attaches failed",
			logger.Event("resource.attach.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count attaches failed")
	}

	var attaches []model.Attach
	offset := int((current - 1) * size)
	if total > 0 {
		if err := db.Order("id desc").Offset(offset).Limit(int(size)).Find(&attaches).Error; err != nil {
			logger.Component("resource.server").Error(ctx, "query attaches failed",
				logger.Event("resource.attach.list.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "query attaches failed")
		}
	}

	records := make([]*resourcev1.AttachInfo, 0, len(attaches))
	for _, a := range attaches {
		records = append(records, toProtoAttach(a))
	}

	return &resourcev1.ListAttachesResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// ListOssConfigs 分页查询多租户 OSS 存储配置列表。
func (s *ResourceServer) ListOssConfigs(ctx context.Context, req *resourcev1.ListOssConfigsRequest) (*resourcev1.ListOssConfigsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "resource database not initialized")
	}

	var reqCurrent, reqSize int64
	if req != nil {
		reqCurrent, reqSize = req.Current, req.Size
	}
	current, size := database.NormalizePage(reqCurrent, reqSize, 10, 100)

	db := s.svcCtx.DB.WithContext(ctx).Model(&model.OssConfig{}).Where("is_deleted = 0")
	if req != nil {
		if cat := strings.TrimSpace(req.GetCategory()); cat != "" {
			db = db.Where("category = ?", cat)
		}
		if code := strings.TrimSpace(req.GetOssCode()); code != "" {
			db = db.Where("oss_code LIKE ?", "%"+code+"%")
		}
	}

	var total int64
	if err := db.Count(&total).Error; err != nil {
		logger.Component("resource.server").Error(ctx, "count oss configs failed",
			logger.Event("resource.oss_config.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count oss configs failed")
	}

	var list []model.OssConfig
	offset := int((current - 1) * size)
	if total > 0 {
		if err := db.Order("id desc").Offset(offset).Limit(int(size)).Find(&list).Error; err != nil {
			logger.Component("resource.server").Error(ctx, "query oss configs failed",
				logger.Event("resource.oss_config.list.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "query oss configs failed")
		}
	}

	records := make([]*resourcev1.OssConfigInfo, 0, len(list))
	for _, item := range list {
		records = append(records, toProtoOssConfig(item))
	}

	return &resourcev1.ListOssConfigsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetUploadChannel 查询当前租户有效 S3/MinIO 直传通道能力与单文件上限（严禁返回任何密钥、内网端点或桶名）。
func (s *ResourceServer) GetUploadChannel(ctx context.Context, _ *resourcev1.GetUploadChannelRequest) (*resourcev1.GetUploadChannelResponse, error) {
	if _, err := jwt.RequireTenantClaims(ctx); err != nil {
		return nil, err
	}
	provider, _, cfg, ossCode, err := s.uploadStorageWithConfigAndCode(ctx, s.svcCtx.DB, "")
	if err != nil {
		return nil, err
	}
	if _, isDirect := provider.(oss.DirectPresigner); !isDirect {
		return nil, status.Error(codes.FailedPrecondition, i18n.Text(ctx,
			"当前租户尚未启用支持预签名直传的 S3/MinIO 对象存储，请先在「对象存储」配置并启用",
			"Current tenant does not have an active S3/MinIO storage supporting presigned uploads",
		))
	}
	return &resourcev1.GetUploadChannelResponse{
		Mode:          "presigned_put",
		StorageDriver: normalizeDriver(cfg.Driver),
		OssCode:       ossCode,
		MaxFileSize:   effectiveDirectMaxFileSize(cfg),
	}, nil
}

// GetAttachSummary 单条 SQL 聚合查询当前租户非受保护附件的全部、启用、停用与未绑定汇总计数。
func (s *ResourceServer) GetAttachSummary(ctx context.Context, _ *resourcev1.GetAttachSummaryRequest) (*resourcev1.GetAttachSummaryResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "resource database not initialized")
	}

	type attachSummaryRow struct {
		Total    int64 `gorm:"column:total"`
		Enabled  int64 `gorm:"column:enabled"`
		Disabled int64 `gorm:"column:disabled"`
		Unbound  int64 `gorm:"column:unbound"`
	}
	var row attachSummaryRow
	err := s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).
		Select(
			"COUNT(*) AS total",
			"COALESCE(SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END), 0) AS enabled",
			"COALESCE(SUM(CASE WHEN status = 2 THEN 1 ELSE 0 END), 0) AS disabled",
			"COALESCE(SUM(CASE WHEN storage_fingerprint = '' THEN 1 ELSE 0 END), 0) AS unbound",
		).
		Where("tenant_id = ? AND is_deleted = 0 AND purpose <> ?", tenant.FromTenant(ctx), commercePrivate).
		Scan(&row).Error
	if err != nil {
		logger.Component("resource.server").Error(ctx, "query attach summary failed",
			logger.Event("resource.attach.summary.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query attach summary failed")
	}
	return &resourcev1.GetAttachSummaryResponse{
		All:      row.Total,
		Enabled:  row.Enabled,
		Disabled: row.Disabled,
		Unbound:  row.Unbound,
	}, nil
}

func normalizePresignResponseContentType(raw string) string {
	ct := strings.TrimSpace(raw)
	if ct == "" || strings.ContainsAny(ct, "\r\n\x00") {
		return "application/octet-stream"
	}
	base, _, err := mime.ParseMediaType(ct)
	if err != nil {
		base = strings.Split(ct, ";")[0]
	}
	base = strings.ToLower(strings.TrimSpace(base))
	if !isSafeInlineContentType(base) {
		return "application/octet-stream"
	}
	return base
}

func isSafeInlineContentType(ct string) bool {
	base, _, err := mime.ParseMediaType(ct)
	if err != nil {
		base = strings.ToLower(strings.TrimSpace(strings.Split(ct, ";")[0]))
	} else {
		base = strings.ToLower(strings.TrimSpace(base))
	}
	switch base {
	case "image/png", "image/jpeg", "image/gif", "image/webp", "application/pdf":
		return true
	default:
		return false
	}
}

func toProtoAttach(a model.Attach) *resourcev1.AttachInfo {
	createTime := ""
	if !a.CreateTime.IsZero() {
		createTime = a.CreateTime.Format("2006-01-02 15:04:05")
	}
	updateTime := ""
	if !a.UpdateTime.IsZero() {
		updateTime = a.UpdateTime.Format("2006-01-02 15:04:05")
	}
	return &resourcev1.AttachInfo{
		Id:              a.ID.Int64(),
		TenantId:        a.TenantID,
		Link:            a.Link,
		Domain:          a.Domain,
		Name:            a.Name,
		OriginalName:    a.OriginalName,
		Extension:       a.Extension,
		AttachSize:      a.AttachSize,
		ContentType:     a.ContentType,
		Status:          int32(a.Status),
		CreateUser:      a.CreateUser.Int64(),
		CreateDept:      a.CreateDept.Int64(),
		CreateTime:      createTime,
		StorageConfigId: a.StorageConfigID.Int64(),
		StorageState:    attachmentStorageState(a),
		Remark:          a.Remark,
		UpdateTime:      updateTime,
	}
}

func toProtoOssConfig(c model.OssConfig) *resourcev1.OssConfigInfo {
	createTime := ""
	if !c.CreateTime.IsZero() {
		createTime = c.CreateTime.Format("2006-01-02 15:04:05")
	}
	return &resourcev1.OssConfigInfo{
		Id:             c.ID.Int64(),
		TenantId:       c.TenantID,
		Category:       c.Category,
		OssCode:        c.OssCode,
		Endpoint:       c.Endpoint,
		AccessKey:      c.AccessKey,
		SecretKey:      maskedSecret(c.SecretKey.String()),
		BucketName:     c.BucketName,
		Region:         c.Region,
		BaseDir:        c.BaseDir,
		Remark:         c.Remark,
		Status:         int32(c.Status),
		CreateTime:     createTime,
		PublicEndpoint: c.PublicEndpoint,
		UsePathStyle:   int32(c.UsePathStyle),
		MaxFileSize:    c.MaxFileSize,
	}
}
