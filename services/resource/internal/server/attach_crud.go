// Package server 实现附件详情查询、展示元数据编辑、启停状态切换及预签名辅助校验。
package server

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/resource/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	crudMaxAttachOriginalNameRunes = 255
	crudMaxAttachExtensionLen      = 32
	crudMaxAttachRemarkRunes       = 500
)

// GetAttachDetail 查询当前租户下指定附件的完整元数据详情（排除已删除与 commerce_private 记录）。
func (s *ResourceServer) GetAttachDetail(ctx context.Context, req *resourcev1.GetAttachDetailRequest) (*resourcev1.GetAttachDetailResponse, error) {
	if req == nil || req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "附件 ID 无效", "Invalid attachment ID"))
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "附件元数据不可用")
	}

	var row model.Attach
	err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), req.GetId()).
		First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, i18n.Text(ctx, "附件不存在或不属于当前租户", "Attachment not found"))
	}
	if err != nil {
		logger.Component("resource.server").Error(ctx, "query attach detail failed",
			logger.Event("resource.attach.detail.failed"),
			logger.Int64("attach_id", req.GetId()),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "附件元数据读取失败")
	}
	if row.Purpose == commercePrivate {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.ResourceAttachPurposeImmutable, xerr.MapErrMsgCtx(ctx, xerr.ResourceAttachPurposeImmutable)))
	}
	return &resourcev1.GetAttachDetailResponse{Attach: toProtoAttach(row)}, nil
}

// UpdateAttach 编辑附件展示文件名与备注说明，严禁修改底层对象 Key 与存储归属。
func (s *ResourceServer) UpdateAttach(ctx context.Context, req *resourcev1.UpdateAttachRequest) (*resourcev1.UpdateAttachResponse, error) {
	if req == nil || req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "附件 ID 无效", "Invalid attachment ID"))
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "附件元数据不可用")
	}

	cleanName, ext, err := validateAttachDisplayName(ctx, req.GetOriginalName(), s.svcCtx.Config.OSS.AllowedExts)
	if err != nil {
		return nil, err
	}
	remark, err := validateAttachRemark(ctx, req.GetRemark())
	if err != nil {
		return nil, err
	}

	tenantID := tenant.FromTenant(ctx)
	var updated model.Attach
	txErr := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current model.Attach
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
			First(&current).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Error(codes.NotFound, i18n.Text(ctx, "附件不存在或不属于当前租户", "Attachment not found"))
			}
			return status.Error(codes.Internal, "附件元数据查询失败")
		}
		if current.Purpose == commercePrivate {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.ResourceAttachPurposeImmutable, xerr.MapErrMsgCtx(ctx, xerr.ResourceAttachPurposeImmutable)))
		}
		currentExt := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(current.Extension)), ".")
		if currentExt != "" && ext != currentExt {
			return status.Error(codes.InvalidArgument, i18n.Text(ctx,
				fmt.Sprintf("不允许跨类型更改文件扩展名（须保持 .%s）", currentExt),
				fmt.Sprintf("File extension must remain .%s", currentExt),
			))
		}

		updates := map[string]any{
			"original_name": cleanName,
			"extension":     ext,
			"remark":        remark,
			"update_time":   time.Now().UTC().Truncate(time.Millisecond),
		}
		if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
			updates["update_user"] = claims.UserID
		}
		res := tx.Model(&model.Attach{}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND purpose <> ?", tenantID, req.GetId(), commercePrivate).
			Updates(updates)
		if res.Error != nil {
			return status.Error(codes.Internal, "更新附件元数据失败")
		}
		if res.RowsAffected == 0 {
			return status.Error(codes.Aborted, "附件状态已变更，请刷新后重试")
		}
		if err := tx.Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).First(&updated).Error; err != nil {
			return status.Error(codes.Internal, "读取更新后附件失败")
		}
		return nil
	})
	if txErr != nil {
		return nil, txErr
	}
	return &resourcev1.UpdateAttachResponse{Attach: toProtoAttach(updated)}, nil
}

// UpdateAttachStatus 切换附件启用（1）或停用（2）状态，拒绝修改 commerce_private 记录。
func (s *ResourceServer) UpdateAttachStatus(ctx context.Context, req *resourcev1.UpdateAttachStatusRequest) (*resourcev1.UpdateAttachStatusResponse, error) {
	if req == nil || req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "附件 ID 无效", "Invalid attachment ID"))
	}
	targetStatus := int(req.GetStatus())
	if targetStatus != 1 && targetStatus != 2 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "附件状态仅支持 1(正常) 或 2(停用)", "Attachment status must be 1 (enabled) or 2 (disabled)"))
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "附件元数据不可用")
	}

	tenantID := tenant.FromTenant(ctx)
	var updated model.Attach
	txErr := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current model.Attach
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
			First(&current).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Error(codes.NotFound, i18n.Text(ctx, "附件不存在或不属于当前租户", "Attachment not found"))
			}
			return status.Error(codes.Internal, "附件元数据查询失败")
		}
		if current.Purpose == commercePrivate {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.ResourceAttachPurposeImmutable, xerr.MapErrMsgCtx(ctx, xerr.ResourceAttachPurposeImmutable)))
		}

		updates := map[string]any{
			"status":      targetStatus,
			"update_time": time.Now().UTC().Truncate(time.Millisecond),
		}
		if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
			updates["update_user"] = claims.UserID
		}
		res := tx.Model(&model.Attach{}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND purpose <> ?", tenantID, req.GetId(), commercePrivate).
			Updates(updates)
		if res.Error != nil {
			return status.Error(codes.Internal, "更新附件状态失败")
		}
		if res.RowsAffected == 0 {
			return status.Error(codes.Aborted, "附件状态已变更，请刷新后重试")
		}
		if err := tx.Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).First(&updated).Error; err != nil {
			return status.Error(codes.Internal, "读取更新后附件失败")
		}
		return nil
	})
	if txErr != nil {
		return nil, txErr
	}
	return &resourcev1.UpdateAttachStatusResponse{Attach: toProtoAttach(updated)}, nil
}

// findAttachmentForPresign 按 attach_id（优先）或 object_key 查询当前租户未删除的附件记录（保留 status 以便区分停用错误码）。
func (s *ResourceServer) findAttachmentForPresign(ctx context.Context, attachID int64, objectKey string) (model.Attach, error) {
	var a model.Attach
	if s.svcCtx.DB == nil {
		return a, status.Error(codes.Unavailable, "附件元数据不可用")
	}
	q := s.svcCtx.DB.WithContext(ctx)
	if attachID > 0 {
		q = q.Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenant.FromTenant(ctx), attachID)
	} else {
		q = q.Where("tenant_id = ? AND name = ? AND is_deleted = 0", tenant.FromTenant(ctx), objectKey)
	}
	err := q.First(&a).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return a, status.Error(codes.NotFound, i18n.Text(ctx, "文件不存在或不属于当前租户", "File not found"))
	}
	if err != nil {
		return a, status.Error(codes.Unavailable, "附件元数据读取失败")
	}
	return a, nil
}

func validateAttachDisplayName(ctx context.Context, raw string, allowedExts []string) (string, string, error) {
	if !utf8.ValidString(raw) {
		return "", "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "文件名包含无效编码", "File name has invalid UTF-8 encoding"))
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "文件名不能为空", "File name is required"))
	}
	if utf8.RuneCountInString(trimmed) > crudMaxAttachOriginalNameRunes {
		return "", "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "文件名长度不能超过 255 个字符", "File name cannot exceed 255 characters"))
	}
	if strings.ContainsRune(trimmed, '\x00') ||
		strings.Contains(trimmed, "/") ||
		strings.Contains(trimmed, "\\") ||
		strings.Contains(trimmed, "..") ||
		trimmed == "." ||
		strings.HasPrefix(trimmed, ".") {
		return "", "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "文件名包含非法路径或字符", "Invalid file name"))
	}
	for _, r := range trimmed {
		if r < 32 || r == 127 || r == ':' || r == '*' || r == '?' || r == '"' || r == '<' || r == '>' || r == '|' {
			return "", "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "文件名包含非法控制字符或保留符号", "File name contains invalid characters"))
		}
	}

	extWithDot := strings.ToLower(path.Ext(trimmed))
	stem := strings.TrimSpace(strings.TrimSuffix(trimmed, path.Ext(trimmed)))
	ext := strings.TrimPrefix(extWithDot, ".")
	if stem == "" || ext == "" {
		return "", "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "文件名必须包含有效的扩展名", "File name must include a valid extension"))
	}
	if len(ext) > crudMaxAttachExtensionLen {
		return "", "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "文件扩展名过长", "File extension is too long"))
	}
	if !isAllowedAttachExt(extWithDot, allowedExts) {
		return "", "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "不支持的文件类型", "Unsupported file type"))
	}
	return trimmed, ext, nil
}

func isAllowedAttachExt(extWithDot string, allowedExts []string) bool {
	if len(allowedExts) == 0 {
		allowedExts = oss.DefaultAllowedExts
	}
	target := strings.ToLower(strings.TrimSpace(extWithDot))
	for _, allowed := range allowedExts {
		norm := strings.ToLower(strings.TrimSpace(allowed))
		if norm == "" {
			continue
		}
		if !strings.HasPrefix(norm, ".") {
			norm = "." + norm
		}
		if target == norm {
			return true
		}
	}
	return false
}

func validateAttachRemark(ctx context.Context, raw string) (string, error) {
	if !utf8.ValidString(raw) || strings.ContainsRune(raw, '\x00') {
		return "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "备注包含非法字符", "Remark contains invalid characters"))
	}
	trimmed := strings.TrimSpace(raw)
	if utf8.RuneCountInString(trimmed) > crudMaxAttachRemarkRunes {
		return "", status.Error(codes.InvalidArgument, i18n.Text(ctx, "备注长度不能超过 500 个字符", "Remark cannot exceed 500 characters"))
	}
	return trimmed, nil
}

func formatAttachmentContentDisposition(originalName string) string {
	cleaned := strings.Map(func(r rune) rune {
		if r < 32 || r == 127 || r == '\r' || r == '\n' {
			return -1
		}
		return r
	}, strings.TrimSpace(originalName))
	cleaned = strings.ReplaceAll(cleaned, "/", "_")
	cleaned = strings.ReplaceAll(cleaned, "\\", "_")
	if cleaned == "" {
		cleaned = "download"
	}

	var asciiFallback strings.Builder
	for _, r := range cleaned {
		if r >= 0x20 && r <= 0x7e && r != '"' && r != '\\' && r != ';' {
			asciiFallback.WriteRune(r)
		} else {
			asciiFallback.WriteByte('_')
		}
	}
	fallback := strings.TrimSpace(asciiFallback.String())
	if fallback == "" {
		fallback = "download"
	}
	return fmt.Sprintf("attachment; filename=%q; filename*=UTF-8''%s", fallback, encodeRFC5987(cleaned))
}

func encodeRFC5987(s string) string {
	const upperHex = "0123456789ABCDEF"
	var sb strings.Builder
	sb.Grow(len(s))
	for i := 0; i < len(s); i++ {
		b := s[i]
		if isRFC5987AttrChar(b) {
			sb.WriteByte(b)
		} else {
			sb.WriteByte('%')
			sb.WriteByte(upperHex[b>>4])
			sb.WriteByte(upperHex[b&0x0f])
		}
	}
	return sb.String()
}

func isRFC5987AttrChar(b byte) bool {
	if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') {
		return true
	}
	switch b {
	case '!', '#', '$', '&', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	default:
		return false
	}
}
