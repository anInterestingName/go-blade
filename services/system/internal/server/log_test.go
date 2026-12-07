package server

import (
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func newLogTestServer(t *testing.T) (*SystemServer, *gorm.DB) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "system_log_query.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.AuditLog{}, &model.ErrorLog{}, &model.UsualLog{}))
	return NewSystemServer(&svc.ServiceContext{DB: db}), db
}

func TestSystemServer_AuditLogListDetailFilteringEscapingAndShortCircuit(t *testing.T) {
	srv, db := newLogTestServer(t)

	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 5, 18, 30, 0, 0, time.UTC)
	t3 := time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)

	rows := []model.AuditLog{
		{
			ID:          snowflake.ID(1001),
			TenantID:    "000000",
			ServiceName: "service-gateway",
			UserID:      snowflake.ID(10),
			Account:     "alice_100%",
			Method:      "POST",
			Path:        `/blade-system/user/100%_test\path`,
			QueryParams: "page=1",
			RequestBody: `{"password":"******","name":"alice"}`,
			StatusCode:  200,
			DurationMs:  15,
			ClientIP:    "10.0.0.1",
			TraceID:     "trace-audit-1",
			CreatedAt:   t1,
		},
		{
			ID:          snowflake.ID(1002),
			TenantID:    "000000",
			ServiceName: "service-commerce",
			UserID:      snowflake.ID(11),
			Account:     "aliceX1000",
			Method:      "DELETE",
			Path:        "/blade-commerce/order/remove",
			QueryParams: "id=2",
			RequestBody: `{"id":"2"}`,
			StatusCode:  403,
			DurationMs:  22,
			ClientIP:    "10.0.0.2",
			TraceID:     "trace-audit-2",
			CreatedAt:   t2,
		},
		{
			ID:          snowflake.ID(1003),
			TenantID:    "100001",
			ServiceName: "service-gateway",
			UserID:      snowflake.ID(20),
			Account:     "other_tenant",
			Method:      "POST",
			Path:        "/blade-system/user/submit",
			RequestBody: `{"secret":"tenant100001-only"}`,
			StatusCode:  200,
			TraceID:     "trace-audit-3",
			CreatedAt:   t3,
		},
	}
	for i := range rows {
		require.NoError(t, db.WithContext(tenant.WithTenant(context.Background(), rows[i].TenantID)).Create(&rows[i]).Error)
	}

	ctx0 := tenant.WithTenant(context.Background(), "000000")
	ctx1 := tenant.WithTenant(context.Background(), "100001")

	// 1. 列表查询：service_name + LIKE 特殊字符转义（% / _ / \）+ 裁剪 request_body + UTC RFC3339
	listResp, err := srv.ListAuditLogs(ctx0, &systemv1.ListAuditLogsRequest{
		Current:     1,
		Size:        10,
		ServiceName: "gateway",
		Account:     "alice_100%",
		Path:        `100%_test\path`,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), listResp.GetTotal())
	require.Len(t, listResp.GetRecords(), 1)
	assert.Equal(t, int64(1001), listResp.GetRecords()[0].GetId())
	assert.Empty(t, listResp.GetRecords()[0].GetRequestBody(), "列表接口必须裁剪 request_body 大字段")
	assert.Equal(t, "2026-12-01T10:00:00Z", listResp.GetRecords()[0].GetCreatedAt())

	// 2. 日期范围过滤（含 YYYY-MM-DD endOfDay 闭区间与非法时间拒绝）
	dateRangeResp, err := srv.ListAuditLogs(ctx0, &systemv1.ListAuditLogsRequest{
		StartTime: "2026-12-05",
		EndTime:   "2026-12-05",
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), dateRangeResp.GetTotal())
	assert.Equal(t, int64(1002), dateRangeResp.GetRecords()[0].GetId())

	_, err = srv.ListAuditLogs(ctx0, &systemv1.ListAuditLogsRequest{StartTime: "not-a-time"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 3. total == 0 短路：仅执行 COUNT，不执行分页 SELECT
	var nonCountQueries atomic.Int32
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:audit_short_circuit", func(tx *gorm.DB) {
		sqlStr := strings.ToLower(tx.Statement.SQL.String())
		if strings.Contains(sqlStr, "blade_log_api") && !strings.Contains(sqlStr, "count(") {
			nonCountQueries.Add(1)
		}
	}))
	emptyResp, err := srv.ListAuditLogs(ctx0, &systemv1.ListAuditLogsRequest{TraceId: "non-existent-trace"})
	require.NoError(t, err)
	assert.Zero(t, emptyResp.GetTotal())
	assert.Empty(t, emptyResp.GetRecords())
	assert.Zero(t, nonCountQueries.Load(), "total == 0 时必须短路跳过分页 SELECT")

	// 4. GetAuditLog 详情返回完整 request_body，且跨租户或不存在返回 NotFound
	detailResp, err := srv.GetAuditLog(ctx0, &systemv1.GetAuditLogRequest{Id: 1001})
	require.NoError(t, err)
	require.NotNil(t, detailResp.GetLog())
	assert.Equal(t, `{"password":"******","name":"alice"}`, detailResp.GetLog().GetRequestBody())
	assert.Equal(t, "2026-12-01T10:00:00Z", detailResp.GetLog().GetCreatedAt())

	_, err = srv.GetAuditLog(ctx0, &systemv1.GetAuditLogRequest{Id: 1003})
	require.Equal(t, codes.NotFound, status.Code(err), "跨租户查询审计详情必须返回 NotFound")
	_, err = srv.GetAuditLog(ctx1, &systemv1.GetAuditLogRequest{Id: 999999})
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = srv.GetAuditLog(ctx0, &systemv1.GetAuditLogRequest{Id: 0})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestSystemServer_ErrorLogListDetailMultiFiltersEscapingAndShortCircuit(t *testing.T) {
	srv, db := newLogTestServer(t)

	t1 := time.Date(2026, 12, 2, 9, 15, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 4, 23, 59, 0, 0, time.UTC)

	rows := []model.ErrorLog{
		{
			ID:          snowflake.ID(2001),
			TenantID:    "000000",
			ServiceName: "service-gateway",
			UserID:      snowflake.ID(100),
			Account:     "ops_admin%",
			Method:      "POST",
			Path:        "/blade-system/user/submit",
			QueryParams: "source=web",
			RequestBody: `{"password":"******"}`,
			StatusCode:  500,
			ErrorType:   "grpc_Internal",
			ErrorMsg:    "db deadlock",
			StackTrace:  "goroutine 1 [running]:\nstack-line-1",
			ClientIP:    "10.0.1.1",
			TraceID:     "trace-err-1",
			CreatedAt:   t1,
		},
		{
			ID:          snowflake.ID(2002),
			TenantID:    "000000",
			ServiceName: "service-commerce",
			UserID:      snowflake.ID(101),
			Account:     "opsXadmin1",
			Method:      "GET",
			Path:        "/blade-commerce/order/list",
			RequestBody: `{"order":"2"}`,
			StatusCode:  502,
			ErrorType:   "panic",
			ErrorMsg:    "nil deref",
			StackTrace:  "goroutine 2 [running]:\nstack-line-2",
			ClientIP:    "10.0.1.2",
			TraceID:     "trace-err-2",
			CreatedAt:   t2,
		},
		{
			ID:          snowflake.ID(2003),
			TenantID:    "100001",
			ServiceName: "service-gateway",
			Account:     "tenant_ops",
			Method:      "POST",
			Path:        "/blade-system/user/submit",
			RequestBody: `{"tenant":"100001"}`,
			StatusCode:  500,
			ErrorType:   "panic",
			ErrorMsg:    "tenant-100001-boom",
			StackTrace:  "tenant-100001-stack",
			TraceID:     "trace-err-3",
			CreatedAt:   t2,
		},
	}
	for i := range rows {
		require.NoError(t, db.WithContext(tenant.WithTenant(context.Background(), rows[i].TenantID)).Create(&rows[i]).Error)
	}

	ctx0 := tenant.WithTenant(context.Background(), "000000")

	// 1. 多维度组合过滤（含原 P0 缺失的 account / status_code / error_type 及 LIKE 转义、时间范围）
	resp, err := srv.ListErrorLogs(ctx0, &systemv1.ListErrorLogsRequest{
		Current:     1,
		Size:        10,
		ServiceName: "gateway",
		Account:     "ops_admin%",
		Method:      "post",
		Path:        "/blade-system/user",
		StatusCode:  500,
		ErrorType:   "grpc_Internal",
		TraceId:     "trace-err-1",
		StartTime:   "2026-12-02T00:00:00Z",
		EndTime:     "2026-12-02 23:59:59",
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), resp.GetTotal())
	require.Len(t, resp.GetRecords(), 1)
	rec := resp.GetRecords()[0]
	assert.Equal(t, int64(2001), rec.GetId())
	assert.Empty(t, rec.GetRequestBody(), "异常日志列表必须裁剪 request_body")
	assert.Empty(t, rec.GetStackTrace(), "异常日志列表必须裁剪 stack_trace")
	assert.Equal(t, "db deadlock", rec.GetErrorMsg())
	assert.Equal(t, "2026-12-02T09:15:00Z", rec.GetCreatedAt())

	// 2. 验证 status_code 与 error_type 精确隔离另一条 502/panic 记录
	resp502, err := srv.ListErrorLogs(ctx0, &systemv1.ListErrorLogsRequest{
		StatusCode: 502,
		ErrorType:  "panic",
		StartTime:  "2026-12-04",
		EndTime:    "2026-12-04",
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), resp502.GetTotal())
	assert.Equal(t, int64(2002), resp502.GetRecords()[0].GetId())

	// 3. total == 0 短路验证
	var nonCountQueries atomic.Int32
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:error_short_circuit", func(tx *gorm.DB) {
		sqlStr := strings.ToLower(tx.Statement.SQL.String())
		if strings.Contains(sqlStr, "blade_log_error") && !strings.Contains(sqlStr, "count(") {
			nonCountQueries.Add(1)
		}
	}))
	emptyResp, err := srv.ListErrorLogs(ctx0, &systemv1.ListErrorLogsRequest{StatusCode: 599})
	require.NoError(t, err)
	assert.Zero(t, emptyResp.GetTotal())
	assert.Zero(t, nonCountQueries.Load())

	// 4. GetErrorLog 详情返回完整 request_body 与 stack_trace，跨租户返回 NotFound
	detailResp, err := srv.GetErrorLog(ctx0, &systemv1.GetErrorLogRequest{Id: 2001})
	require.NoError(t, err)
	require.NotNil(t, detailResp.GetLog())
	assert.Equal(t, `{"password":"******"}`, detailResp.GetLog().GetRequestBody())
	assert.Equal(t, "goroutine 1 [running]:\nstack-line-1", detailResp.GetLog().GetStackTrace())
	assert.Equal(t, "2026-12-02T09:15:00Z", detailResp.GetLog().GetCreatedAt())

	_, err = srv.GetErrorLog(ctx0, &systemv1.GetErrorLogRequest{Id: 2003})
	require.Equal(t, codes.NotFound, status.Code(err), "跨租户查询异常详情必须返回 NotFound")
	_, err = srv.GetErrorLog(ctx0, &systemv1.GetErrorLogRequest{Id: 0})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestSystemServer_UsualLogsTimeRangeNoUpperAndUTCReport(t *testing.T) {
	srv, db := newLogTestServer(t)

	ctx0 := tenant.WithTenant(context.Background(), "000000")
	ctx0 = jwt.WithClaims(ctx0, &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   888,
		Account:  "reporter",
	})

	// 1. ReportUsualLogs 写入 UTC 时间戳并脱敏敏感凭据
	before := time.Now().UTC().Add(-2 * time.Second)
	reportResp, err := srv.ReportUsualLogs(ctx0, &systemv1.ReportUsualLogsRequest{
		ClientIp:  "10.1.2.3",
		UserAgent: "Mozilla/5.0",
		Logs: []*systemv1.ClientLogEntry{
			{
				Type:    "error",
				Message: "password=secret123 boom_50%",
				Url:     "https://app.example.com/view?access_token=jwt999",
			},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), reportResp.GetAccepted())
	after := time.Now().UTC().Add(2 * time.Second)

	var stored model.UsualLog
	require.NoError(t, db.WithContext(ctx0).First(&stored).Error)
	assert.False(t, stored.CreateTime.UTC().Before(before))
	assert.False(t, stored.CreateTime.UTC().After(after))
	assert.Equal(t, "ERROR", stored.LogLevel)
	assert.NotContains(t, stored.RequestURI, "jwt999")
	assert.NotContains(t, stored.LogData, "secret123")

	// 2. ListUsualLogs：校验不含 UPPER(log_level)、支持时间范围与 LIKE 转义、输出 UTC RFC3339
	var sawUpperLogLevel atomic.Bool
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:no_upper_log_level", func(tx *gorm.DB) {
		if strings.Contains(strings.ToUpper(tx.Statement.SQL.String()), "UPPER(LOG_LEVEL)") {
			sawUpperLogLevel.Store(true)
		}
	}))

	listResp, err := srv.ListUsualLogs(ctx0, &systemv1.ListUsualLogsRequest{
		Current:    1,
		Size:       10,
		ServiceId:  "saber-web",
		LogLevel:   "error",
		RequestUri: "/view",
		StartTime:  before.Format(time.RFC3339),
		EndTime:    after.Format(time.RFC3339),
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), listResp.GetTotal())
	assert.False(t, sawUpperLogLevel.Load(), "ListUsualLogs 不得使用 UPPER(log_level) 破坏索引")
	_, parseErr := time.Parse(time.RFC3339, listResp.GetRecords()[0].GetCreateTime())
	require.NoError(t, parseErr, "ListUsualLogs create_time 必须输出 RFC3339 UTC")
	assert.True(t, strings.HasSuffix(listResp.GetRecords()[0].GetCreateTime(), "Z"))

	// 3. 跨租户 GetUsualLog 返回 NotFound
	ctx1 := tenant.WithTenant(context.Background(), "100001")
	_, err = srv.GetUsualLog(ctx1, &systemv1.GetUsualLogRequest{Id: stored.ID.Int64()})
	require.Equal(t, codes.NotFound, status.Code(err))
}
