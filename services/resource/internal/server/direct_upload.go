// Package server 实现 S3/MinIO 预签名直传会话闭环与 Local 代理降级分流。
package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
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

const (
	uploadSessionStatusPending   = 1
	uploadSessionStatusCompleted = 2
	uploadSessionStatusAborted   = 3
	uploadSessionStatusExpired   = 4

	defaultDirectUploadSessionExpires = 15 * time.Minute
	directUploadProxyURL              = "/blade-resource/oss/endpoint/put-file"
	directUploadHeadReadBytes         = 512
	maxAttachFilenameRunes            = 255
	maxAttachExtensionLen             = 32
	maxAttachRemarkRunes              = 500
	maxDeclaredContentTypeLen         = 128
)

// InitDirectUpload 初始化预签名直传会话；对 local/memory 驱动返回 proxy 降级指引，对 S3/MinIO 签发绑定 Content-Length 的直传 PUT URL。
func (s *ResourceServer) InitDirectUpload(ctx context.Context, req *resourcev1.InitDirectUploadRequest) (*resourcev1.InitDirectUploadResponse, error) {
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "请求参数不能为空")
	}

	size := req.GetSize()
	if size <= 0 {
		return nil, status.Error(codes.InvalidArgument, "文件大小必须大于 0")
	}

	remark := strings.TrimSpace(req.GetRemark())
	if !utf8.ValidString(remark) || utf8.RuneCountInString(remark) > maxAttachRemarkRunes {
		return nil, status.Error(codes.InvalidArgument, "备注说明不能超过 500 个字符")
	}

	declaredCT := strings.TrimSpace(req.GetContentType())
	if strings.ContainsAny(declaredCT, "\r\n\x00") || len(declaredCT) > maxDeclaredContentTypeLen {
		return nil, status.Error(codes.InvalidArgument, "Content-Type 格式无效或过长")
	}

	provider, identity, cfg, err := s.uploadStorageWithConfig(ctx, s.svcCtx.DB, req.GetOssCode())
	if err != nil {
		return nil, err
	}

	cleanName, ext, err := validateDirectFilename(req.GetOriginalFilename(), cfg.AllowedExts)
	if err != nil {
		return nil, err
	}

	presigner, isDirect := provider.(oss.DirectPresigner)
	if !isDirect {
		if size > oss.DefaultMaxFileSize {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSizeMismatch))
		}
		return &resourcev1.InitDirectUploadResponse{
			Mode:        "proxy",
			MaxFileSize: oss.DefaultMaxFileSize,
			ProxyUrl:    directUploadProxyURL,
		}, nil
	}

	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "上传会话数据库不可用")
	}

	effectiveMaxSize := effectiveDirectMaxFileSize(cfg)
	if size > effectiveMaxSize {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSizeMismatch))
	}

	objectKey, uploadURL, requiredHeaders, err := presigner.PresignedPutURLWithOptions(
		ctx,
		cleanName,
		defaultDirectUploadSessionExpires,
		oss.PresignPutOptions{ContentLength: size},
	)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	userID := snowflake.ID(claims.UserID)
	deptID := snowflake.ID(claims.DeptID)
	session := model.AttachUploadSession{
		ID:                  snowflake.NextID(),
		ObjectKey:           objectKey,
		OriginalName:        cleanName,
		Extension:           ext,
		DeclaredSize:        size,
		DeclaredContentType: declaredCT,
		Remark:              remark,
		StorageConfigID:     identity.StorageConfigID,
		StorageFingerprint:  identity.StorageFingerprint,
		ExpiresAt:           now.Add(defaultDirectUploadSessionExpires),
		TenantID:            claims.TenantID,
		CreateUser:          userID,
		CreateDept:          deptID,
		UpdateUser:          userID,
		Status:              uploadSessionStatusPending,
	}
	if err := s.svcCtx.DB.WithContext(ctx).Create(&session).Error; err != nil {
		logger.Component("resource.direct_upload").Error(ctx, "create upload session failed",
			logger.Event("resource.direct_upload.session_create.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "创建上传会话失败")
	}

	return &resourcev1.InitDirectUploadResponse{
		Mode:            "presigned_put",
		UploadId:        session.ID.Int64(),
		ObjectKey:       objectKey,
		UploadUrl:       uploadURL,
		Method:          http.MethodPut,
		RequiredHeaders: requiredHeaders,
		Expires:         int64(defaultDirectUploadSessionExpires.Seconds()),
		MaxFileSize:     effectiveMaxSize,
	}, nil
}

// CompleteDirectUpload 在事务外核验对象存在性、大小及 512B 文件头魔数后，通过短事务 FOR SHARE/FOR UPDATE 锁序幂等落库。
func (s *ResourceServer) CompleteDirectUpload(ctx context.Context, req *resourcev1.CompleteDirectUploadRequest) (*resourcev1.CompleteDirectUploadResponse, error) {
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetUploadId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "上传会话 ID 无效")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "上传会话数据库不可用")
	}

	tenantID := claims.TenantID
	userID := snowflake.ID(claims.UserID)

	// 1. 事务外读取上传会话并校验租户与发起人归属
	var session model.AttachUploadSession
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", req.GetUploadId(), tenantID).
		First(&session).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionNotFound))
		}
		return nil, status.Error(codes.Unavailable, "上传会话查询失败")
	}
	if session.CreateUser != userID {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionNotFound))
	}

	// 已完成会话幂等返回对应附件详情
	if session.Status == uploadSessionStatusCompleted && session.AttachID > 0 {
		attach, loadErr := s.loadCompletedAttach(ctx, s.svcCtx.DB, session.AttachID, tenantID)
		if loadErr != nil {
			return nil, loadErr
		}
		return &resourcev1.CompleteDirectUploadResponse{Attach: toProtoAttach(attach)}, nil
	}
	if session.Status == uploadSessionStatusExpired {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionExpired))
	}
	if session.Status != uploadSessionStatusPending {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionStateInvalid))
	}
	now := time.Now().UTC()
	if !session.ExpiresAt.After(now) {
		res := s.svcCtx.DB.WithContext(ctx).Model(&model.AttachUploadSession{}).
			Where("id = ? AND tenant_id = ? AND status = ? AND is_deleted = 0", session.ID, tenantID, uploadSessionStatusPending).
			Updates(map[string]any{
				"status":      uploadSessionStatusExpired,
				"update_user": userID,
				"update_time": now.Truncate(time.Millisecond),
			})
		if res.Error != nil {
			return nil, status.Error(codes.Unavailable, "上传会话状态更新失败")
		}
		if res.RowsAffected == 1 {
			if provider, _, pErr := s.resolveSessionProviderDB(ctx, s.svcCtx.DB, session.StorageConfigID, session.StorageFingerprint); pErr == nil && provider != nil {
				s.compensateDeleteObject(ctx, provider, session.ObjectKey)
			}
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionExpired))
		}
		// CAS 未命中时绝不删除对象，复查会话最新状态（可能已被并发请求置为 completed）。
		var latest model.AttachUploadSession
		if err := s.svcCtx.DB.WithContext(ctx).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", session.ID, tenantID).
			First(&latest).Error; err == nil {
			if latest.Status == uploadSessionStatusCompleted && latest.AttachID > 0 {
				attach, loadErr := s.loadCompletedAttach(ctx, s.svcCtx.DB, latest.AttachID, tenantID)
				if loadErr != nil {
					return nil, loadErr
				}
				return &resourcev1.CompleteDirectUploadResponse{Attach: toProtoAttach(attach)}, nil
			}
			if latest.Status == uploadSessionStatusExpired {
				return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionExpired))
			}
			if latest.Status != uploadSessionStatusPending {
				return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionStateInvalid))
			}
		}
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionExpired))
	}

	// 2. 事务外解析会话原绑定 Provider（禁止回落至其他配置）
	provider, cfg, err := s.resolveSessionProviderDB(ctx, s.svcCtx.DB, session.StorageConfigID, session.StorageFingerprint)
	if err != nil {
		return nil, err
	}

	// 3. 事务外 StatObject 核验对象存在与实际大小
	statter, ok := provider.(oss.ObjectStatter)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "当前存储驱动不支持对象元数据探测")
	}
	info, statErr := statter.StatObject(ctx, session.ObjectKey)
	if statErr != nil {
		if isOSSNotFoundError(statErr) {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadObjectMissing))
		}
		return nil, status.Error(codes.Unavailable, "探测上传对象失败，请稍后重试")
	}
	effectiveMaxSize := effectiveDirectMaxFileSize(cfg)
	if info.Size <= 0 || info.Size != session.DeclaredSize || info.Size > effectiveMaxSize {
		s.compensateDeleteObject(ctx, provider, session.ObjectKey)
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSizeMismatch))
	}

	// 4. 事务外 ReadObjectHead(512B) 结合文件头魔数核验安全内容类型
	headReader, ok := provider.(oss.ObjectHeadReader)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "当前存储驱动不支持文件头探测")
	}
	head, headErr := headReader.ReadObjectHead(ctx, session.ObjectKey, directUploadHeadReadBytes)
	if headErr != nil {
		if isOSSNotFoundError(headErr) {
			return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadObjectMissing))
		}
		return nil, status.Error(codes.Unavailable, "读取上传对象头部失败，请稍后重试")
	}
	resolvedCT, contentErr := validateUploadedObjectContent(session.DeclaredContentType, session.OriginalName, head, cfg.AllowedExts)
	if contentErr != nil {
		s.compensateDeleteObject(ctx, provider, session.ObjectKey)
		return nil, contentErr
	}

	// 5. 短事务：FOR SHARE 锁 blade_oss 校指纹 -> FOR UPDATE 锁会话复核过期并 CAS (1->2) -> 插入 blade_attach
	var attach model.Attach
	var expiredInTx bool
	txErr := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if session.StorageConfigID > 0 {
			var cfgRow model.OssConfig
			if err := tx.Clauses(clause.Locking{Strength: "SHARE"}).
				Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, session.StorageConfigID).
				First(&cfgRow).Error; err != nil {
				return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceStorageChanged))
			}
			if storageFingerprint(modelStorageConfig(cfgRow, s.svcCtx.Config.OSS)) != session.StorageFingerprint {
				return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceStorageChanged))
			}
		} else if storageFingerprint(s.svcCtx.Config.OSS) != session.StorageFingerprint {
			return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceStorageChanged))
		}

		var locked model.AttachUploadSession
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", session.ID, tenantID).
			First(&locked).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionNotFound))
			}
			return err
		}
		if locked.CreateUser != userID {
			return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionNotFound))
		}
		if locked.Status == uploadSessionStatusCompleted && locked.AttachID > 0 {
			loaded, loadErr := s.loadCompletedAttach(ctx, tx, locked.AttachID, tenantID)
			if loadErr != nil {
				return loadErr
			}
			attach = loaded
			return nil
		}
		if locked.Status == uploadSessionStatusExpired {
			return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionExpired))
		}
		if locked.Status != uploadSessionStatusPending {
			return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionStateInvalid))
		}
		txNow := time.Now().UTC()
		if !locked.ExpiresAt.After(txNow) {
			res := tx.WithContext(ctx).Model(&model.AttachUploadSession{}).
				Where("id = ? AND tenant_id = ? AND status = ? AND is_deleted = 0", locked.ID, tenantID, uploadSessionStatusPending).
				Updates(map[string]any{
					"status":      uploadSessionStatusExpired,
					"update_user": userID,
					"update_time": txNow.Truncate(time.Millisecond),
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionStateInvalid))
			}
			expiredInTx = true
			return nil
		}

		completedAt := time.Now().UTC().Truncate(time.Millisecond)
		link, domain := buildDirectAttachLinkAndDomain(cfg, locked.ObjectKey)
		attach = model.Attach{
			ID:                 snowflake.NextID(),
			StorageConfigID:    locked.StorageConfigID,
			StorageFingerprint: locked.StorageFingerprint,
			TenantID:           tenantID,
			Link:               link,
			Domain:             domain,
			Name:               locked.ObjectKey,
			OriginalName:       locked.OriginalName,
			Extension:          locked.Extension,
			AttachSize:         info.Size,
			ContentType:        resolvedCT,
			Remark:             locked.Remark,
			Status:             1,
			CreateUser:         locked.CreateUser,
			CreateDept:         locked.CreateDept,
			UpdateUser:         userID,
		}
		if err := tx.WithContext(ctx).Create(&attach).Error; err != nil {
			return err
		}

		res := tx.WithContext(ctx).Model(&model.AttachUploadSession{}).
			Where("id = ? AND tenant_id = ? AND status = ? AND is_deleted = 0", locked.ID, tenantID, uploadSessionStatusPending).
			Updates(map[string]any{
				"status":       uploadSessionStatusCompleted,
				"attach_id":    attach.ID,
				"completed_at": &completedAt,
				"update_user":  userID,
				"update_time":  completedAt,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionStateInvalid))
		}
		return nil
	})
	if txErr != nil {
		// 未通过 CAS 取得终态前绝不删远端对象，保留 pending 供幂等重试或交由 UploadSessionCleaner 兜底
		if errors.Is(txErr, context.Canceled) || errors.Is(txErr, context.DeadlineExceeded) {
			return nil, status.FromContextError(txErr).Err()
		}
		if _, ok := status.FromError(txErr); ok {
			return nil, txErr
		}
		logger.Component("resource.direct_upload").Error(ctx, "complete direct upload transaction failed",
			logger.Event("resource.direct_upload.complete.failed"),
			logger.Int64("upload_id", session.ID.Int64()),
			logger.Err(txErr),
		)
		return nil, status.Error(codes.Internal, "附件落库失败，请重新发起上传")
	}
	if expiredInTx {
		s.compensateDeleteObject(ctx, provider, session.ObjectKey)
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionExpired))
	}

	return &resourcev1.CompleteDirectUploadResponse{Attach: toProtoAttach(attach)}, nil
}

// AbortDirectUpload 先通过短事务 FOR UPDATE 原子将 pending 会话置为 aborted(3)，提交成功后再事务外尽力清理远端对象。
func (s *ResourceServer) AbortDirectUpload(ctx context.Context, req *resourcev1.AbortDirectUploadRequest) (*resourcev1.AbortDirectUploadResponse, error) {
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetUploadId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "上传会话 ID 无效")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "上传会话数据库不可用")
	}

	tenantID := claims.TenantID
	userID := snowflake.ID(claims.UserID)

	var session model.AttachUploadSession
	txErr := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var locked model.AttachUploadSession
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id = ? AND tenant_id = ? AND is_deleted = 0", req.GetUploadId(), tenantID).
			First(&locked).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionNotFound))
			}
			return err
		}
		if locked.CreateUser != userID {
			return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionNotFound))
		}
		if locked.Status != uploadSessionStatusPending {
			return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionStateInvalid))
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		res := tx.WithContext(ctx).Model(&model.AttachUploadSession{}).
			Where("id = ? AND tenant_id = ? AND status = ? AND is_deleted = 0", locked.ID, tenantID, uploadSessionStatusPending).
			Updates(map[string]any{
				"status":      uploadSessionStatusAborted,
				"update_user": userID,
				"update_time": now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionStateInvalid))
		}
		session = locked
		return nil
	})
	if txErr != nil {
		if _, ok := status.FromError(txErr); ok {
			return nil, txErr
		}
		return nil, status.Error(codes.Internal, "中止上传会话失败")
	}

	// 仅在原子 CAS 1->3 提交成功后，才在事务外解析原绑定 Provider 尽力清理远端对象（404 视为已清理）。
	if provider, _, pErr := s.resolveSessionProviderDB(ctx, s.svcCtx.DB, session.StorageConfigID, session.StorageFingerprint); pErr == nil && provider != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if delErr := provider.DeleteObject(cleanupCtx, session.ObjectKey); delErr != nil && !isOSSNotFoundError(delErr) {
			logger.Component("resource.direct_upload").Warn(ctx, "abort direct upload object cleanup failed",
				logger.Event("resource.direct_upload.abort_cleanup.warn"),
				logger.Int64("upload_id", session.ID.Int64()),
				logger.Err(delErr),
			)
		}
		cancel()
	}
	return &resourcev1.AbortDirectUploadResponse{Success: true}, nil
}

func effectiveDirectMaxFileSize(cfg oss.Config) int64 {
	limit := cfg.DirectMaxFileSize
	if limit <= 0 {
		return oss.DefaultDirectMaxFileSize
	}
	if limit > oss.MaxDirectMaxFileSize {
		return oss.MaxDirectMaxFileSize
	}
	return limit
}

func validateDirectFilename(raw string, allowedExts []string) (cleanName string, ext string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", status.Error(codes.InvalidArgument, "文件名不能为空")
	}
	if !utf8.ValidString(trimmed) || utf8.RuneCountInString(trimmed) > maxAttachFilenameRunes {
		return "", "", status.Error(codes.InvalidArgument, "文件名长度或编码无效")
	}
	if strings.ContainsRune(trimmed, '\x00') || strings.ContainsAny(trimmed, "/\\") || strings.Contains(trimmed, "..") || strings.HasPrefix(trimmed, ".") {
		return "", "", status.Error(codes.InvalidArgument, "文件名包含非法路径或穿越字符")
	}
	for _, r := range trimmed {
		if r < 32 || r == 127 || strings.ContainsRune(":*?\"<>|", r) {
			return "", "", status.Error(codes.InvalidArgument, "文件名包含非法控制字符")
		}
	}
	rawExt := strings.ToLower(path.Ext(trimmed))
	stem := strings.TrimSpace(strings.TrimSuffix(trimmed, path.Ext(trimmed)))
	extNoDot := strings.TrimPrefix(rawExt, ".")
	if stem == "" || extNoDot == "" || len(extNoDot) > maxAttachExtensionLen {
		return "", "", status.Error(codes.InvalidArgument, "文件必须包含有效的扩展名")
	}
	if !isAllowedExt(rawExt, allowedExts) {
		return "", "", xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadContentInvalid))
	}
	return trimmed, extNoDot, nil
}

func isAllowedExt(ext string, allowedExts []string) bool {
	if len(allowedExts) == 0 {
		allowedExts = oss.DefaultAllowedExts
	}
	norm := strings.ToLower(strings.TrimSpace(ext))
	if norm == "" {
		return false
	}
	if !strings.HasPrefix(norm, ".") {
		norm = "." + norm
	}
	for _, item := range allowedExts {
		a := strings.ToLower(strings.TrimSpace(item))
		if a == "" {
			continue
		}
		if !strings.HasPrefix(a, ".") {
			a = "." + a
		}
		if a == norm {
			return true
		}
	}
	return false
}

func validateUploadedObjectContent(declaredCT, filename string, head []byte, allowedExts []string) (string, error) {
	ext := strings.ToLower(path.Ext(strings.TrimSpace(filename)))
	if !isAllowedExt(ext, allowedExts) || len(head) == 0 {
		return "", xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadContentInvalid))
	}
	if hasDangerousBinaryMagic(head) {
		return "", xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadContentInvalid))
	}

	resolved := oss.ResolveSafeContentType(declaredCT, filename, head)
	switch ext {
	case ".pdf", ".jpg", ".jpeg", ".png", ".gif", ".webp":
		if resolved == "application/octet-stream" {
			return "", xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadContentInvalid))
		}
	case ".zip", ".docx", ".xlsx":
		if !hasZIPMagic(head) {
			return "", xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadContentInvalid))
		}
	case ".txt":
		if bytes.IndexByte(head, 0) >= 0 {
			return "", xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadContentInvalid))
		}
	}
	return resolved, nil
}

func hasDangerousBinaryMagic(head []byte) bool {
	if bytes.HasPrefix(head, []byte("MZ")) || bytes.HasPrefix(head, []byte("\x7fELF")) || bytes.HasPrefix(head, []byte("#!")) {
		return true
	}
	for _, magic := range [][]byte{
		{0xfe, 0xed, 0xfa, 0xce},
		{0xfe, 0xed, 0xfa, 0xcf},
		{0xce, 0xfa, 0xed, 0xfe},
		{0xcf, 0xfa, 0xed, 0xfe},
		{0xca, 0xfe, 0xba, 0xbe},
	} {
		if bytes.HasPrefix(head, magic) {
			return true
		}
	}
	return false
}

func hasZIPMagic(head []byte) bool {
	return bytes.HasPrefix(head, []byte("PK\x03\x04")) ||
		bytes.HasPrefix(head, []byte("PK\x05\x06")) ||
		bytes.HasPrefix(head, []byte("PK\x07\x08"))
}

func (s *ResourceServer) resolveSessionProviderDB(ctx context.Context, db *gorm.DB, storageConfigID snowflake.ID, fingerprint string) (oss.Provider, oss.Config, error) {
	if fingerprint == "" {
		return nil, oss.Config{}, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceStorageChanged))
	}
	if storageConfigID == 0 {
		cfg := s.svcCtx.Config.OSS
		if storageFingerprint(cfg) != fingerprint || s.svcCtx.DefaultProvider == nil {
			return nil, oss.Config{}, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceStorageChanged))
		}
		return s.svcCtx.DefaultProvider, cfg, nil
	}

	var row model.OssConfig
	if err := db.WithContext(ctx).
		Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), storageConfigID).
		First(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, oss.Config{}, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceStorageChanged))
		}
		return nil, oss.Config{}, status.Error(codes.Unavailable, "存储配置查询失败")
	}
	cfg := modelStorageConfig(row, s.svcCtx.Config.OSS)
	if storageFingerprint(cfg) != fingerprint {
		return nil, oss.Config{}, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceStorageChanged))
	}
	provider, err := s.providerForModelConfig(ctx, row, cfg)
	if err != nil {
		return nil, oss.Config{}, status.Error(codes.Unavailable, "原存储驱动初始化失败")
	}
	return provider, cfg, nil
}

func (s *ResourceServer) loadCompletedAttach(ctx context.Context, db *gorm.DB, attachID snowflake.ID, tenantID string) (model.Attach, error) {
	var attach model.Attach
	if err := db.WithContext(ctx).
		Where("id = ? AND tenant_id = ? AND is_deleted = 0", attachID, tenantID).
		First(&attach).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return attach, xerr.ToGrpcError(xerr.NewCode(xerr.ResourceUploadSessionStateInvalid))
		}
		return attach, status.Error(codes.Unavailable, "附件记录查询失败")
	}
	return attach, nil
}

func (s *ResourceServer) compensateDeleteObject(ctx context.Context, provider oss.Provider, objectKey string) {
	if provider == nil || strings.TrimSpace(objectKey) == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := provider.DeleteObject(cleanupCtx, objectKey); err != nil && !isOSSNotFoundError(err) {
		logger.Component("resource.direct_upload").Error(ctx, "compensate delete direct upload object failed",
			logger.Event("resource.direct_upload.compensation.failed"),
			logger.String("object_key", objectKey),
			logger.Err(err),
		)
	}
}

func isOSSNotFoundError(err error) bool {
	var ce *xerr.CodeError
	return errors.As(err, &ce) && ce.Code == xerr.NotFound
}

func buildDirectAttachLinkAndDomain(cfg oss.Config, objectKey string) (link string, domain string) {
	endpoint := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	if endpoint == "" {
		return fileContentLink(objectKey), ""
	}
	bucket := strings.TrimSpace(cfg.BucketName)
	if bucket == "" {
		bucket = oss.DefaultBucketName
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" {
		return fmt.Sprintf("%s/%s/%s", endpoint, bucket, objectKey), endpoint
	}
	basePath := strings.TrimRight(parsed.Path, "/")
	if cfg.UsePathStyleEnabled() {
		return fmt.Sprintf("%s://%s%s/%s/%s", parsed.Scheme, parsed.Host, basePath, bucket, objectKey), endpoint
	}
	return fmt.Sprintf("%s://%s.%s%s/%s", parsed.Scheme, bucket, parsed.Host, basePath, objectKey), endpoint
}
