package server

import (
	"context"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/services/system/internal/model"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ListAuditLogs 分页查询 API 操作审计日志列表（自动遵循多租户隔离）。
func (s *SystemServer) ListAuditLogs(ctx context.Context, req *systemv1.ListAuditLogsRequest) (*systemv1.ListAuditLogsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.AuditLog{})
	if acc := strings.TrimSpace(req.GetAccount()); acc != "" {
		query = query.Where("account LIKE ?", "%"+acc+"%")
	}
	if m := strings.TrimSpace(req.GetMethod()); m != "" {
		query = query.Where("method = ?", strings.ToUpper(m))
	}
	if p := strings.TrimSpace(req.GetPath()); p != "" {
		query = query.Where("path LIKE ?", "%"+p+"%")
	}
	if req.GetStatusCode() > 0 {
		query = query.Where("status_code = ?", req.GetStatusCode())
	}
	if tid := strings.TrimSpace(req.GetTraceId()); tid != "" {
		query = query.Where("trace_id = ?", tid)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count audit logs failed: %v", err)
		return nil, status.Error(codes.Internal, "count audit logs failed")
	}

	var logs []model.AuditLog
	offset := int((current - 1) * size)
	if err := query.Order("id desc").Offset(offset).Limit(int(size)).Find(&logs).Error; err != nil {
		logx.WithContext(ctx).Errorf("list audit logs failed: %v", err)
		return nil, status.Error(codes.Internal, "list audit logs failed")
	}

	records := make([]*systemv1.AuditLogInfo, 0, len(logs))
	for _, item := range logs {
		createdAtStr := ""
		if !item.CreatedAt.IsZero() {
			createdAtStr = item.CreatedAt.Format("2006-01-02 15:04:05")
		}
		records = append(records, &systemv1.AuditLogInfo{
			Id:          item.ID.Int64(),
			TenantId:    item.TenantID,
			ServiceName: item.ServiceName,
			UserId:      item.UserID.Int64(),
			Account:     item.Account,
			Method:      item.Method,
			Path:        item.Path,
			QueryParams: item.QueryParams,
			RequestBody: item.RequestBody,
			StatusCode:  int32(item.StatusCode),
			DurationMs:  item.DurationMs,
			ClientIp:    item.ClientIP,
			TraceId:     item.TraceID,
			CreatedAt:   createdAtStr,
		})
	}

	return &systemv1.ListAuditLogsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// ListErrorLogs 分页查询系统全局异常日志列表（自动遵循多租户隔离）。
func (s *SystemServer) ListErrorLogs(ctx context.Context, req *systemv1.ListErrorLogsRequest) (*systemv1.ListErrorLogsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.ErrorLog{})
	if svcName := strings.TrimSpace(req.GetServiceName()); svcName != "" {
		query = query.Where("service_name LIKE ?", "%"+svcName+"%")
	}
	if m := strings.TrimSpace(req.GetMethod()); m != "" {
		query = query.Where("method = ?", strings.ToUpper(m))
	}
	if p := strings.TrimSpace(req.GetPath()); p != "" {
		query = query.Where("path LIKE ?", "%"+p+"%")
	}
	if tid := strings.TrimSpace(req.GetTraceId()); tid != "" {
		query = query.Where("trace_id = ?", tid)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logx.WithContext(ctx).Errorf("count error logs failed: %v", err)
		return nil, status.Error(codes.Internal, "count error logs failed")
	}

	var logs []model.ErrorLog
	offset := int((current - 1) * size)
	if err := query.Order("id desc").Offset(offset).Limit(int(size)).Find(&logs).Error; err != nil {
		logx.WithContext(ctx).Errorf("list error logs failed: %v", err)
		return nil, status.Error(codes.Internal, "list error logs failed")
	}

	records := make([]*systemv1.ErrorLogInfo, 0, len(logs))
	for _, item := range logs {
		createdAtStr := ""
		if !item.CreatedAt.IsZero() {
			createdAtStr = item.CreatedAt.Format("2006-01-02 15:04:05")
		}
		records = append(records, &systemv1.ErrorLogInfo{
			Id:          item.ID.Int64(),
			TenantId:    item.TenantID,
			ServiceName: item.ServiceName,
			UserId:      item.UserID.Int64(),
			Account:     item.Account,
			Method:      item.Method,
			Path:        item.Path,
			QueryParams: item.QueryParams,
			RequestBody: item.RequestBody,
			StatusCode:  int32(item.StatusCode),
			ErrorType:   item.ErrorType,
			ErrorMsg:    item.ErrorMsg,
			StackTrace:  item.StackTrace,
			ClientIp:    item.ClientIP,
			TraceId:     item.TraceID,
			CreatedAt:   createdAtStr,
		})
	}

	return &systemv1.ListErrorLogsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}
