package server

import (
	"context"
	"errors"
	"strings"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

var logServerLogger = logger.Component("system.server.log")

func escapeLikePattern(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

func parseLogFilterTime(raw string, endOfDay bool) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t.UTC(), nil
		}
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05"} {
		if t, err := time.ParseInLocation(layout, trimmed, time.UTC); err == nil {
			return t.UTC(), nil
		}
	}
	if t, err := time.ParseInLocation("2006-01-02", trimmed, time.UTC); err == nil {
		if endOfDay {
			return t.Add(24*time.Hour - time.Millisecond).UTC(), nil
		}
		return t.UTC(), nil
	}
	return time.Time{}, status.Error(codes.InvalidArgument, "时间格式无效，请使用 RFC3339、YYYY-MM-DD HH:mm:ss 或 YYYY-MM-DD")
}

func formatLogTimeRFC3339(ts time.Time) string {
	if ts.IsZero() {
		return ""
	}
	return ts.UTC().Format(time.RFC3339)
}

func toAuditLogInfo(item *model.AuditLog, includeBody bool) *systemv1.AuditLogInfo {
	if item == nil {
		return nil
	}
	reqBody := ""
	if includeBody {
		reqBody = item.RequestBody
	}
	return &systemv1.AuditLogInfo{
		Id:          item.ID.Int64(),
		TenantId:    item.TenantID,
		ServiceName: item.ServiceName,
		UserId:      item.UserID.Int64(),
		Account:     item.Account,
		Method:      item.Method,
		Path:        item.Path,
		QueryParams: item.QueryParams,
		RequestBody: reqBody,
		StatusCode:  int32(item.StatusCode),
		DurationMs:  item.DurationMs,
		ClientIp:    item.ClientIP,
		TraceId:     item.TraceID,
		CreatedAt:   formatLogTimeRFC3339(item.CreatedAt),
	}
}

func toErrorLogInfo(item *model.ErrorLog, includePayload bool) *systemv1.ErrorLogInfo {
	if item == nil {
		return nil
	}
	reqBody := ""
	stackTrace := ""
	if includePayload {
		reqBody = item.RequestBody
		stackTrace = item.StackTrace
	}
	return &systemv1.ErrorLogInfo{
		Id:          item.ID.Int64(),
		TenantId:    item.TenantID,
		ServiceName: item.ServiceName,
		UserId:      item.UserID.Int64(),
		Account:     item.Account,
		Method:      item.Method,
		Path:        item.Path,
		QueryParams: item.QueryParams,
		RequestBody: reqBody,
		StatusCode:  int32(item.StatusCode),
		ErrorType:   item.ErrorType,
		ErrorMsg:    item.ErrorMsg,
		StackTrace:  stackTrace,
		ClientIp:    item.ClientIP,
		TraceId:     item.TraceID,
		CreatedAt:   formatLogTimeRFC3339(item.CreatedAt),
	}
}

// ListAuditLogs 分页查询 API 操作审计日志列表（自动遵循多租户隔离；列表裁剪 request_body 大字段，完整报文由 GetAuditLog 返回）。
func (s *SystemServer) ListAuditLogs(ctx context.Context, req *systemv1.ListAuditLogsRequest) (*systemv1.ListAuditLogsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	var startAt, endAt *time.Time
	if raw := strings.TrimSpace(req.GetStartTime()); raw != "" {
		parsed, err := parseLogFilterTime(raw, false)
		if err != nil {
			return nil, err
		}
		startAt = &parsed
	}
	if raw := strings.TrimSpace(req.GetEndTime()); raw != "" {
		parsed, err := parseLogFilterTime(raw, true)
		if err != nil {
			return nil, err
		}
		endAt = &parsed
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.AuditLog{})
	if svcName := strings.TrimSpace(req.GetServiceName()); svcName != "" {
		query = query.Where(`service_name LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(svcName)+"%")
	}
	if acc := strings.TrimSpace(req.GetAccount()); acc != "" {
		query = query.Where(`account LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(acc)+"%")
	}
	if m := strings.TrimSpace(req.GetMethod()); m != "" {
		query = query.Where("method = ?", strings.ToUpper(m))
	}
	if p := strings.TrimSpace(req.GetPath()); p != "" {
		query = query.Where(`path LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(p)+"%")
	}
	if req.GetStatusCode() > 0 {
		query = query.Where("status_code = ?", req.GetStatusCode())
	}
	if tid := strings.TrimSpace(req.GetTraceId()); tid != "" {
		query = query.Where("trace_id = ?", tid)
	}
	if startAt != nil {
		query = query.Where("created_at >= ?", *startAt)
	}
	if endAt != nil {
		query = query.Where("created_at <= ?", *endAt)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logServerLogger.Error(ctx, "count audit logs failed",
			logger.Event("system.audit_log.count_failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count audit logs failed")
	}

	var logs []model.AuditLog
	if total > 0 {
		offset := int((current - 1) * size)
		if err := query.Omit("request_body").Order("id desc").Offset(offset).Limit(int(size)).Find(&logs).Error; err != nil {
			logServerLogger.Error(ctx, "list audit logs failed",
				logger.Event("system.audit_log.list_failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "list audit logs failed")
		}
	}

	records := make([]*systemv1.AuditLogInfo, 0, len(logs))
	for i := range logs {
		records = append(records, toAuditLogInfo(&logs[i], false))
	}

	return &systemv1.ListAuditLogsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetAuditLog 按主键查询当前租户下的单条 API 操作审计日志完整详情（含脱敏 request_body）。
func (s *SystemServer) GetAuditLog(ctx context.Context, req *systemv1.GetAuditLogRequest) (*systemv1.GetAuditLogResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "审计日志ID无效")
	}

	var row model.AuditLog
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("id = ? AND tenant_id = ?", req.GetId(), tenant.FromTenant(ctx)).
		First(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "审计日志记录不存在")
		}
		logServerLogger.Error(ctx, "get audit log detail failed",
			logger.Event("system.audit_log.detail_failed"),
			logger.Int64("log_id", req.GetId()),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "查询审计日志详情失败")
	}
	return &systemv1.GetAuditLogResponse{
		Log: toAuditLogInfo(&row, true),
	}, nil
}

// ListErrorLogs 分页查询系统全局异常日志列表（自动遵循多租户隔离；列表裁剪 request_body 与 stack_trace 大字段，完整载荷由 GetErrorLog 返回）。
func (s *SystemServer) ListErrorLogs(ctx context.Context, req *systemv1.ListErrorLogsRequest) (*systemv1.ListErrorLogsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	var startAt, endAt *time.Time
	if raw := strings.TrimSpace(req.GetStartTime()); raw != "" {
		parsed, err := parseLogFilterTime(raw, false)
		if err != nil {
			return nil, err
		}
		startAt = &parsed
	}
	if raw := strings.TrimSpace(req.GetEndTime()); raw != "" {
		parsed, err := parseLogFilterTime(raw, true)
		if err != nil {
			return nil, err
		}
		endAt = &parsed
	}

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.ErrorLog{})
	if svcName := strings.TrimSpace(req.GetServiceName()); svcName != "" {
		query = query.Where(`service_name LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(svcName)+"%")
	}
	if acc := strings.TrimSpace(req.GetAccount()); acc != "" {
		query = query.Where(`account LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(acc)+"%")
	}
	if m := strings.TrimSpace(req.GetMethod()); m != "" {
		query = query.Where("method = ?", strings.ToUpper(m))
	}
	if p := strings.TrimSpace(req.GetPath()); p != "" {
		query = query.Where(`path LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(p)+"%")
	}
	if req.GetStatusCode() > 0 {
		query = query.Where("status_code = ?", req.GetStatusCode())
	}
	if errType := strings.TrimSpace(req.GetErrorType()); errType != "" {
		query = query.Where(`error_type LIKE ? ESCAPE '\'`, "%"+escapeLikePattern(errType)+"%")
	}
	if tid := strings.TrimSpace(req.GetTraceId()); tid != "" {
		query = query.Where("trace_id = ?", tid)
	}
	if startAt != nil {
		query = query.Where("created_at >= ?", *startAt)
	}
	if endAt != nil {
		query = query.Where("created_at <= ?", *endAt)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logServerLogger.Error(ctx, "count error logs failed",
			logger.Event("system.error_log.count_failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count error logs failed")
	}

	var logs []model.ErrorLog
	if total > 0 {
		offset := int((current - 1) * size)
		if err := query.Omit("request_body", "stack_trace").Order("id desc").Offset(offset).Limit(int(size)).Find(&logs).Error; err != nil {
			logServerLogger.Error(ctx, "list error logs failed",
				logger.Event("system.error_log.list_failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "list error logs failed")
		}
	}

	records := make([]*systemv1.ErrorLogInfo, 0, len(logs))
	for i := range logs {
		records = append(records, toErrorLogInfo(&logs[i], false))
	}

	return &systemv1.ListErrorLogsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetErrorLog 按主键查询当前租户下的单条系统全局异常日志完整详情（含脱敏 request_body 与 stack_trace）。
func (s *SystemServer) GetErrorLog(ctx context.Context, req *systemv1.GetErrorLogRequest) (*systemv1.GetErrorLogResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "异常日志ID无效")
	}

	var row model.ErrorLog
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("id = ? AND tenant_id = ?", req.GetId(), tenant.FromTenant(ctx)).
		First(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "异常日志记录不存在")
		}
		logServerLogger.Error(ctx, "get error log detail failed",
			logger.Event("system.error_log.detail_failed"),
			logger.Int64("log_id", req.GetId()),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "查询异常日志详情失败")
	}
	return &systemv1.GetErrorLogResponse{
		Log: toErrorLogInfo(&row, true),
	}, nil
}
