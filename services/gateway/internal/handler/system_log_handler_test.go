package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type systemLogContractStub struct {
	systemv1.SystemServiceClient

	lastAuditListReq *systemv1.ListAuditLogsRequest
	lastAuditGetReq  *systemv1.GetAuditLogRequest
	lastErrorListReq *systemv1.ListErrorLogsRequest
	lastErrorGetReq  *systemv1.GetErrorLogRequest
	lastUsualListReq *systemv1.ListUsualLogsRequest
}

func (s *systemLogContractStub) GetUser(ctx context.Context, in *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       in.GetUserId(),
			TenantId: tenant.FromTenant(ctx),
			Account:  "admin",
			Name:     "Admin",
			RoleId:   "1",
			Status:   1,
		},
		Roles:       []string{"administrator"},
		Permissions: []string{"log:api:list", "log:error:list", "log:usual:list"},
	}, nil
}

func (s *systemLogContractStub) ListAuditLogs(_ context.Context, in *systemv1.ListAuditLogsRequest, _ ...grpc.CallOption) (*systemv1.ListAuditLogsResponse, error) {
	s.lastAuditListReq = in
	return &systemv1.ListAuditLogsResponse{
		Records: []*systemv1.AuditLogInfo{
			{
				Id:          9007199254741001,
				TenantId:    "100001",
				ServiceName: "service-gateway",
				UserId:      9007199254740001,
				Account:     "admin",
				Method:      "POST",
				Path:        "/blade-system/user/submit",
				StatusCode:  200,
				TraceId:     "trace-audit-gw",
				CreatedAt:   "2026-12-07T08:00:00Z",
			},
		},
		Total:   1,
		Size:    in.GetSize(),
		Current: in.GetCurrent(),
	}, nil
}

func (s *systemLogContractStub) GetAuditLog(ctx context.Context, in *systemv1.GetAuditLogRequest, _ ...grpc.CallOption) (*systemv1.GetAuditLogResponse, error) {
	s.lastAuditGetReq = in
	if tenant.FromTenant(ctx) != "100001" || in.GetId() != 9007199254741001 {
		return nil, status.Error(codes.NotFound, "审计日志记录不存在")
	}
	return &systemv1.GetAuditLogResponse{
		Log: &systemv1.AuditLogInfo{
			Id:          9007199254741001,
			TenantId:    "100001",
			ServiceName: "service-gateway",
			UserId:      9007199254740001,
			Account:     "admin",
			Method:      "POST",
			Path:        "/blade-system/user/submit",
			QueryParams: "token=******",
			RequestBody: `{"password":"******","name":"alice"}`,
			StatusCode:  200,
			TraceId:     "trace-audit-gw",
			CreatedAt:   "2026-12-07T08:00:00Z",
		},
	}, nil
}

func (s *systemLogContractStub) ListErrorLogs(_ context.Context, in *systemv1.ListErrorLogsRequest, _ ...grpc.CallOption) (*systemv1.ListErrorLogsResponse, error) {
	s.lastErrorListReq = in
	return &systemv1.ListErrorLogsResponse{
		Records: []*systemv1.ErrorLogInfo{
			{
				Id:          9007199254742001,
				TenantId:    "100001",
				ServiceName: "service-gateway",
				UserId:      9007199254740001,
				Account:     "ops_admin",
				Method:      "POST",
				Path:        "/blade-desk/crash",
				StatusCode:  500,
				ErrorType:   "panic",
				ErrorMsg:    "simulated boom",
				TraceId:     "trace-err-gw",
				CreatedAt:   "2026-12-07T08:05:00Z",
			},
		},
		Total:   1,
		Size:    in.GetSize(),
		Current: in.GetCurrent(),
	}, nil
}

func (s *systemLogContractStub) GetErrorLog(ctx context.Context, in *systemv1.GetErrorLogRequest, _ ...grpc.CallOption) (*systemv1.GetErrorLogResponse, error) {
	s.lastErrorGetReq = in
	if tenant.FromTenant(ctx) != "100001" || in.GetId() != 9007199254742001 {
		return nil, status.Error(codes.NotFound, "异常日志记录不存在")
	}
	return &systemv1.GetErrorLogResponse{
		Log: &systemv1.ErrorLogInfo{
			Id:          9007199254742001,
			TenantId:    "100001",
			ServiceName: "service-gateway",
			UserId:      9007199254740001,
			Account:     "ops_admin",
			Method:      "POST",
			Path:        "/blade-desk/crash",
			QueryParams: "token=******",
			RequestBody: `{"password":"******"}`,
			StatusCode:  500,
			ErrorType:   "panic",
			ErrorMsg:    "simulated boom",
			StackTrace:  "goroutine 1 [running]:\nmain.go:42",
			TraceId:     "trace-err-gw",
			CreatedAt:   "2026-12-07T08:05:00Z",
		},
	}, nil
}

func (s *systemLogContractStub) ListUsualLogs(_ context.Context, in *systemv1.ListUsualLogsRequest, _ ...grpc.CallOption) (*systemv1.ListUsualLogsResponse, error) {
	s.lastUsualListReq = in
	return &systemv1.ListUsualLogsResponse{
		Records: []*systemv1.UsualLogInfo{
			{
				Id:         9007199254743001,
				TenantId:   "100001",
				ServiceId:  "saber-web",
				LogLevel:   "ERROR",
				CreateTime: "2026-12-07T08:10:00Z",
			},
		},
		Total:   1,
		Size:    in.GetSize(),
		Current: in.GetCurrent(),
	}, nil
}

func TestGatewaySystemLogs_ListQueryAliasesAndDetailTenantIsolation(t *testing.T) {
	stub := &systemLogContractStub{}
	cfg := config.Config{
		Auth: config.AuthConfig{AccessSecret: "system-log-handler-test-secret-32c"},
	}
	cfg.RestConf = rest.RestConf{Host: "127.0.0.1", Port: 0}
	svcCtx := svc.NewServiceContext(cfg)
	t.Cleanup(svcCtx.Close)
	svcCtx.SystemClient = stub

	server := rest.MustNewServer(cfg.RestConf)
	t.Cleanup(server.Stop)
	RegisterHandlers(server, svcCtx)

	makeToken := func(tenantID string, userID int64) string {
		tok, err := svcCtx.JWTHandler.GenerateToken(jwt.TokenPayload{
			TenantID: tenantID,
			UserID:   userID,
			RoleID:   "1",
			RoleName: "administrator",
			Account:  "admin",
			UserName: "Admin",
		})
		require.NoError(t, err)
		return "bearer " + tok.AccessToken
	}

	tok100001 := makeToken("100001", 9007199254740001)
	tok100002 := makeToken("100002", 9007199254740002)

	// 1. Audit list：支持驼峰别名 serviceName / statusCode / traceId / startTime / endTime
	reqAuditList := httptest.NewRequest(http.MethodGet,
		"/blade-system/log/api/list?current=1&size=20&serviceName=service-gateway&account=admin&statusCode=200&traceId=trace-audit-gw&startTime=2026-12-07T00:00:00Z&endTime=2026-12-07T23:59:59Z", nil)
	reqAuditList.Header.Set("Blade-Auth", tok100001)
	reqAuditList.Header.Set(tenant.HeaderTenantID, "100001")
	wAuditList := httptest.NewRecorder()
	server.ServeHTTP(wAuditList, reqAuditList)
	require.Equal(t, http.StatusOK, wAuditList.Code)
	require.NotNil(t, stub.lastAuditListReq)
	assert.Equal(t, "service-gateway", stub.lastAuditListReq.GetServiceName())
	assert.Equal(t, int32(200), stub.lastAuditListReq.GetStatusCode())
	assert.Equal(t, "trace-audit-gw", stub.lastAuditListReq.GetTraceId())
	assert.Equal(t, "2026-12-07T00:00:00Z", stub.lastAuditListReq.GetStartTime())
	assert.Equal(t, "2026-12-07T23:59:59Z", stub.lastAuditListReq.GetEndTime())
	assert.NotContains(t, wAuditList.Body.String(), `"request_body"`)

	// 2. Audit detail：本租户返回完整 request_body，跨租户返回 404
	reqAuditDetail := httptest.NewRequest(http.MethodGet, "/blade-system/log/api/detail?id=9007199254741001", nil)
	reqAuditDetail.Header.Set("Blade-Auth", tok100001)
	reqAuditDetail.Header.Set(tenant.HeaderTenantID, "100001")
	wAuditDetail := httptest.NewRecorder()
	server.ServeHTTP(wAuditDetail, reqAuditDetail)
	require.Equal(t, http.StatusOK, wAuditDetail.Code)
	var auditDetailResp response.Response[AuditLogInfoVO]
	require.NoError(t, json.Unmarshal(wAuditDetail.Body.Bytes(), &auditDetailResp))
	assert.Equal(t, int64(9007199254741001), auditDetailResp.Data.ID.Int64())
	assert.Contains(t, auditDetailResp.Data.RequestBody, "******")
	assert.Equal(t, "2026-12-07T08:00:00Z", auditDetailResp.Data.CreatedAt)

	reqAuditCross := httptest.NewRequest(http.MethodGet, "/blade-system/log/api/detail?id=9007199254741001", nil)
	reqAuditCross.Header.Set("Blade-Auth", tok100002)
	reqAuditCross.Header.Set(tenant.HeaderTenantID, "100002")
	wAuditCross := httptest.NewRecorder()
	server.ServeHTTP(wAuditCross, reqAuditCross)
	require.Equal(t, http.StatusOK, wAuditCross.Code)
	var auditCrossResp response.Response[AuditLogInfoVO]
	require.NoError(t, json.Unmarshal(wAuditCross.Body.Bytes(), &auditCrossResp))
	assert.Equal(t, 404, auditCrossResp.Code)
	assert.False(t, auditCrossResp.Success)
	assert.Empty(t, auditCrossResp.Data.RequestBody)

	// 3. Error list：支持 account / statusCode / errorType / serviceName / startTime / endTime 全部过滤参数透传
	reqErrList := httptest.NewRequest(http.MethodGet,
		"/blade-system/log/error/list?current=1&size=15&serviceName=service-gateway&account=ops_admin&statusCode=500&errorType=panic&traceId=trace-err-gw&startTime=2026-12-07&endTime=2026-12-07", nil)
	reqErrList.Header.Set("Blade-Auth", tok100001)
	reqErrList.Header.Set(tenant.HeaderTenantID, "100001")
	wErrList := httptest.NewRecorder()
	server.ServeHTTP(wErrList, reqErrList)
	require.Equal(t, http.StatusOK, wErrList.Code)
	require.NotNil(t, stub.lastErrorListReq)
	assert.Equal(t, "service-gateway", stub.lastErrorListReq.GetServiceName())
	assert.Equal(t, "ops_admin", stub.lastErrorListReq.GetAccount())
	assert.Equal(t, int32(500), stub.lastErrorListReq.GetStatusCode())
	assert.Equal(t, "panic", stub.lastErrorListReq.GetErrorType())
	assert.Equal(t, "trace-err-gw", stub.lastErrorListReq.GetTraceId())
	assert.Equal(t, "2026-12-07", stub.lastErrorListReq.GetStartTime())
	assert.Equal(t, "2026-12-07", stub.lastErrorListReq.GetEndTime())
	assert.NotContains(t, wErrList.Body.String(), `"request_body"`)
	assert.NotContains(t, wErrList.Body.String(), `"stack_trace"`)

	// 4. Error detail：本租户返回完整 request_body 与 stack_trace，跨租户返回 404
	reqErrDetail := httptest.NewRequest(http.MethodGet, "/blade-system/log/error/detail?id=9007199254742001", nil)
	reqErrDetail.Header.Set("Blade-Auth", tok100001)
	reqErrDetail.Header.Set(tenant.HeaderTenantID, "100001")
	wErrDetail := httptest.NewRecorder()
	server.ServeHTTP(wErrDetail, reqErrDetail)
	require.Equal(t, http.StatusOK, wErrDetail.Code)
	var errDetailResp response.Response[ErrorLogInfoVO]
	require.NoError(t, json.Unmarshal(wErrDetail.Body.Bytes(), &errDetailResp))
	assert.Equal(t, int64(9007199254742001), errDetailResp.Data.ID.Int64())
	assert.Contains(t, errDetailResp.Data.RequestBody, "******")
	assert.Contains(t, errDetailResp.Data.StackTrace, "main.go:42")

	reqErrCross := httptest.NewRequest(http.MethodGet, "/blade-system/log/error/detail?id=9007199254742001", nil)
	reqErrCross.Header.Set("Blade-Auth", tok100002)
	reqErrCross.Header.Set(tenant.HeaderTenantID, "100002")
	wErrCross := httptest.NewRecorder()
	server.ServeHTTP(wErrCross, reqErrCross)
	require.Equal(t, http.StatusOK, wErrCross.Code)
	var errCrossResp response.Response[ErrorLogInfoVO]
	require.NoError(t, json.Unmarshal(wErrCross.Body.Bytes(), &errCrossResp))
	assert.Equal(t, 404, errCrossResp.Code)
	assert.False(t, errCrossResp.Success)
	assert.Empty(t, errCrossResp.Data.StackTrace)

	// 5. Usual list：支持 startTime / endTime 透传
	reqUsualList := httptest.NewRequest(http.MethodGet,
		"/blade-system/log/usual/list?current=1&size=10&logLevel=ERROR&startTime=2026-12-07T00:00:00Z&endTime=2026-12-07T23:59:59Z", nil)
	reqUsualList.Header.Set("Blade-Auth", tok100001)
	reqUsualList.Header.Set(tenant.HeaderTenantID, "100001")
	wUsualList := httptest.NewRecorder()
	server.ServeHTTP(wUsualList, reqUsualList)
	require.Equal(t, http.StatusOK, wUsualList.Code)
	require.NotNil(t, stub.lastUsualListReq)
	assert.Equal(t, "ERROR", stub.lastUsualListReq.GetLogLevel())
	assert.Equal(t, "2026-12-07T00:00:00Z", stub.lastUsualListReq.GetStartTime())
	assert.Equal(t, "2026-12-07T23:59:59Z", stub.lastUsualListReq.GetEndTime())
}
