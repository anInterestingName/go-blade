// Package handler 验证 mail.v1.MailService 网关契约路由的鉴权、精确 RBAC、StrictJSON、脱敏审计、限流组与错误码还原。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type mailIdentityStub struct {
	systemv1.SystemServiceClient
	role  string
	perms []string
}

func (m *mailIdentityStub) GetUser(_ context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	role := m.role
	if role == "" {
		role = "operator"
	}
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       req.GetUserId(),
			TenantId: "000000",
			Account:  "mail_ops",
			Name:     "邮件运维",
			RoleId:   "2001",
			DeptId:   100,
			Status:   1,
		},
		Roles:       []string{role},
		Permissions: append([]string(nil), m.perms...),
	}, nil
}

type mailClientMock struct {
	mailv1.MailServiceClient
	lastSaveChannel  *mailv1.SaveMailChannelRequest
	lastDiagnose     *mailv1.DiagnoseMailChannelRequest
	lastSaveTemplate *mailv1.SaveMailTemplateRequest
	lastListLogs     *mailv1.ListMailDeliveryLogsRequest

	saveChannelErr  error
	diagnoseErr     error
	saveTemplateErr error
}

func (m *mailClientMock) GetMailOverview(_ context.Context, _ *mailv1.GetMailOverviewRequest, _ ...grpc.CallOption) (*mailv1.MailOverview, error) {
	return &mailv1.MailOverview{
		TenantId:         "000000",
		IsPlatformTenant: true,
		ChannelMode:      "CUSTOM",
		PolicyRevision:   1,
		EffectiveSource:  "CUSTOM",
		Ready:            true,
		KeyringReady:     true,
		EffectiveSummary: &mailv1.MailEffectiveSummary{
			Source:      "CUSTOM",
			Available:   true,
			ChannelId:   90001,
			ChannelName: "Primary SMTP",
			Provider:    "SMTP",
			Host:        "smtp.resend.com",
			Port:        587,
		},
	}, nil
}

func (m *mailClientMock) SaveMailChannel(_ context.Context, req *mailv1.SaveMailChannelRequest, _ ...grpc.CallOption) (*mailv1.MailChannel, error) {
	m.lastSaveChannel = req
	if m.saveChannelErr != nil {
		return nil, m.saveChannelErr
	}
	return &mailv1.MailChannel{
		Id:                   90001,
		Name:                 req.GetName(),
		Provider:             req.GetProvider(),
		Host:                 req.GetHost(),
		Port:                 req.GetPort(),
		SecurityMode:         req.GetSecurityMode(),
		FromAddress:          req.GetFromAddress(),
		CredentialConfigured: true,
		CredentialVersion:    1,
		Revision:             1,
		TenantId:             "000000",
	}, nil
}

func (m *mailClientMock) DiagnoseMailChannel(_ context.Context, req *mailv1.DiagnoseMailChannelRequest, _ ...grpc.CallOption) (*mailv1.DiagnoseMailChannelResponse, error) {
	m.lastDiagnose = req
	if m.diagnoseErr != nil {
		return nil, m.diagnoseErr
	}
	return &mailv1.DiagnoseMailChannelResponse{
		ChannelId:      req.GetChannelId(),
		ChannelName:    "Primary SMTP",
		Provider:       "SMTP",
		Ok:             true,
		Summary:        "四段连通性诊断通过",
		TotalLatencyMs: 25,
		Steps: []*mailv1.MailDiagnosticStep{
			{Stage: "CREDENTIAL", Status: "PASSED", Message: "ok"},
			{Stage: "NETWORK_TLS", Status: "PASSED", Message: "ok"},
			{Stage: "AUTH", Status: "PASSED", Message: "ok"},
			{Stage: "TEST_DELIVERY", Status: "PASSED", Message: "ok"},
		},
	}, nil
}

func (m *mailClientMock) SaveMailTemplate(_ context.Context, req *mailv1.SaveMailTemplateRequest, _ ...grpc.CallOption) (*mailv1.MailTemplate, error) {
	m.lastSaveTemplate = req
	if m.saveTemplateErr != nil {
		return nil, m.saveTemplateErr
	}
	return &mailv1.MailTemplate{
		Id:           91001,
		SceneCode:    req.GetSceneCode(),
		Locale:       req.GetLocale(),
		Format:       req.GetFormat(),
		EditMode:     req.GetEditMode(),
		Subject:      req.GetSubject(),
		IsCustomized: true,
		Revision:     1,
	}, nil
}

func (m *mailClientMock) ListMailDeliveryLogs(_ context.Context, req *mailv1.ListMailDeliveryLogsRequest, _ ...grpc.CallOption) (*mailv1.ListMailDeliveryLogsResponse, error) {
	m.lastListLogs = req
	return &mailv1.ListMailDeliveryLogsResponse{
		Total:   1,
		Current: req.GetCurrent(),
		Size:    req.GetSize(),
		Records: []*mailv1.MailDeliveryLog{
			{
				Id:              92001,
				SceneCode:       "auth.login_code",
				RecipientMasked: "a***e@example.com",
				SubjectPreview:  "登录验证码通知",
				SendStatus:      "SENT",
			},
		},
	}, nil
}

func setupMailGatewayHTTP(t *testing.T, rateLimit int) (*rest.Server, *svc.ServiceContext, *ContractRuntime, *mailClientMock, *mailIdentityStub, string) {
	t.Helper()
	jwtHandler, err := jwt.NewJWTHandler("mail-gateway-test-secret-key-32bytes!", time.Hour, 2*time.Hour, "blade")
	require.NoError(t, err)
	tok, err := jwtHandler.GenerateToken(jwt.TokenPayload{
		TenantID: "000000",
		UserID:   1001,
		DeptID:   100,
		RoleID:   "2001",
		RoleName: "operator",
		Account:  "mail_ops",
		UserName: "邮件运维",
	})
	require.NoError(t, err)

	identity := &mailIdentityStub{role: "operator"}
	mailMock := &mailClientMock{}
	auditRec := auditlog.NewMemoryRecorder()
	errRec := errorlog.NewMemoryRecorder()

	svcCtx := &svc.ServiceContext{
		Config: config.Config{
			RateLimit: ratelimit.Config{
				Rate:   rateLimit,
				Window: time.Minute,
			},
		},
		JWTHandler:     jwtHandler,
		TokenValidator: jwtHandler,
		SystemClient:   identity,
		MailClient:     mailMock,
		AuditRecorder:  auditRec,
		AuditPipeline:  auditRec,
		ErrorRecorder:  errRec,
		ErrorPipeline:  errRec,
	}
	if rateLimit > 0 {
		svcCtx.RateLimiter = ratelimit.NewLimiter(svcCtx.Config.RateLimit)
	}

	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	rt := registerHandlers(server, svcCtx)
	return server, svcCtx, rt, mailMock, identity, tok.AccessToken
}

func doMailGW(server *rest.Server, method, path, body, token, remoteIP string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if remoteIP != "" {
		req.RemoteAddr = remoteIP + ":54321"
	} else {
		req.RemoteAddr = "198.51.100.55:54321"
	}
	req.Header.Set("Blade-Tenant-Id", "000000")
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Blade-Auth", "bearer "+token)
	}
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)
	return w
}

func TestMailGateway_AuthExactRBACStrictJSONAndAuditOmission(t *testing.T) {
	server, svcCtx, _, mailMock, identity, tok := setupMailGatewayHTTP(t, 0)

	// 1. 未认证返回 401 且强制 Cache-Control: no-store。
	w := doMailGW(server, http.MethodGet, "/blade-system/mail/overview", "", "", "")
	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))

	// 2. 精确权限边界：即使角色为 administrator，未授予 system:mail:view 仍必须返回 403。
	identity.role = "administrator"
	identity.perms = []string{"system:mail:log:view"}
	w = doMailGW(server, http.MethodGet, "/blade-system/mail/overview", "", tok, "")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))

	// 具备 system:mail:view 可正常查询概览，但写通道仍需 system:mail:channel:edit。
	identity.perms = []string{"system:mail:view"}
	w = doMailGW(server, http.MethodGet, "/blade-system/mail/overview", "", tok, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"channelId":"90001"`)

	w = doMailGW(server, http.MethodPost, "/blade-system/mail/channel/save",
		`{"name":"SMTP","provider":"SMTP","host":"smtp.resend.com","port":587,"securityMode":"STARTTLS","username":"resend","secret":"re_live_secret_123","fromAddress":"no-reply@example.com"}`,
		tok, "")
	require.Equal(t, http.StatusForbidden, w.Code)

	// 3. JSON_STRICT 拒绝未知字段（含蛇形或多余键）。
	identity.perms = []string{"system:mail:channel:edit"}
	w = doMailGW(server, http.MethodPost, "/blade-system/mail/channel/save",
		`{"name":"SMTP","provider":"SMTP","fromAddress":"no-reply@example.com","unknownField":"bad"}`,
		tok, "")
	require.Contains(t, w.Body.String(), `"code":400`)
	require.Nil(t, mailMock.lastSaveChannel)

	// 4. 合法保存通道：响应不回显凭据、返回 id 字符串、且 omit_audit_payload=true 确保审计日志绝不落盘 secret 明文。
	const secretPlain = "re_live_super_sensitive_secret_987654"
	w = doMailGW(server, http.MethodPost, "/blade-system/mail/channel/save",
		`{"name":"Primary SMTP","provider":"SMTP","host":"smtp.resend.com","port":587,"securityMode":"STARTTLS","username":"resend","secret":"`+secretPlain+`","fromAddress":"no-reply@example.com"}`,
		tok, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.NotContains(t, w.Body.String(), secretPlain)
	require.Contains(t, w.Body.String(), `"credentialConfigured":true`)
	require.Contains(t, w.Body.String(), `"id":"90001"`)
	require.Equal(t, secretPlain, mailMock.lastSaveChannel.GetSecret())

	// 检查审计日志记录：请求体已被 omit_audit_payload 省略且绝不包含凭据明文。
	entries := svcCtx.AuditRecorder.Entries()
	require.NotEmpty(t, entries)
	for _, entry := range entries {
		rawEntry, err := json.Marshal(entry)
		require.NoError(t, err)
		require.NotContains(t, string(rawEntry), secretPlain)
	}

	// 验证全局敏感键脱敏同样覆盖 password / api_key / apiKey / secret。
	sanitized := auditlog.MaskJSON([]byte(`{"password":"p1","api_key":"k1","apiKey":"k2","secret":"s1","name":"ok"}`))
	require.NotContains(t, sanitized, "p1")
	require.NotContains(t, sanitized, "k1")
	require.NotContains(t, sanitized, "k2")
	require.NotContains(t, sanitized, "s1")
	require.Contains(t, sanitized, `"name":"ok"`)
}

func TestMailGateway_ErrorCodeRoundTripsAndDiagnoseRateLimitGroup(t *testing.T) {
	server, _, rt, mailMock, identity, tok := setupMailGatewayHTTP(t, 2)
	identity.perms = []string{
		"system:mail:channel:edit",
		"system:mail:template:edit",
		"system:mail:test",
		"system:mail:log:view",
	}

	// 1. 验证上游业务错误码 48403 / 48407 / 48409 / 48411 / 48412 无损透传。
	channelErrCases := []struct {
		code int
		msg  string
	}{
		{xerr.MailChannelConflict, "邮件通道配置已被修改，请刷新后重试"},
		{xerr.MailSSRFBlocked, "目标邮件地址被安全策略拦截"},
		{xerr.MailHeaderInjection, "邮件头字段包含非法换行或控制字符"},
	}
	for i, tc := range channelErrCases {
		mailMock.saveChannelErr = xerr.ToGrpcError(xerr.NewCodeError(tc.code, tc.msg))
		ip := "198.51.100." + string(rune('1'+i))
		w := doMailGW(server, http.MethodPost, "/blade-system/mail/channel/save",
			`{"name":"ErrTest","provider":"SMTP","host":"smtp.resend.com","port":587,"securityMode":"STARTTLS","username":"resend","secret":"abc","fromAddress":"no-reply@example.com"}`,
			tok, ip)
		var env struct {
			Code int    `json:"code"`
			Msg  string `json:"msg"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
		require.Equal(t, tc.code, env.Code)
	}
	mailMock.saveChannelErr = nil

	mailMock.saveTemplateErr = xerr.ToGrpcError(xerr.NewCodeError(xerr.MailTemplateInvalid, "缺少必选变量: code"))
	w := doMailGW(server, http.MethodPost, "/blade-system/mail/template/save",
		`{"sceneCode":"auth.login_code","locale":"zh-CN","format":"HTML","editMode":"STRUCTURED","subject":"test"}`,
		tok, "198.51.100.10")
	require.Contains(t, w.Body.String(), `"code":48409`)

	mailMock.diagnoseErr = xerr.ToGrpcError(xerr.NewCodeError(xerr.MailTestRateLimited, "测试邮件发送过于频繁，请稍后再试"))
	w = doMailGW(server, http.MethodPost, "/blade-system/mail/channel/diagnose",
		`{"channelId":"90001","testRecipient":"ops@example.com"}`,
		tok, "198.51.100.11")
	require.Contains(t, w.Body.String(), `"code":48412`)
	mailMock.diagnoseErr = nil

	// 2. 验证诊断接口绑定独立限流组 mail-diagnose 且 BYPASS_REPLAY 允许同一请求体重复发起直到命中网关 429。
	probe := httptest.NewRequest(http.MethodPost, "/blade-system/mail/channel/diagnose", nil)
	require.Equal(t, "mail-diagnose", rt.RateLimitGroup(probe))

	const body = `{"channelId":"90001","testRecipient":"ops@example.com"}`
	for attempt := 1; attempt <= 3; attempt++ {
		resp := doMailGW(server, http.MethodPost, "/blade-system/mail/channel/diagnose", body, tok, "198.51.100.20")
		if attempt <= 2 {
			require.Equal(t, http.StatusOK, resp.Code)
			require.Contains(t, resp.Body.String(), `"ok":true`)
		} else {
			require.Equal(t, http.StatusTooManyRequests, resp.Code)
		}
	}

	// 3. 验证日志查询路由权限与查询参数绑定。
	logResp := doMailGW(server, http.MethodGet, "/blade-system/mail/logs/list?current=1&size=20&sceneCode=auth.login_code&sendStatus=SENT", "", tok, "198.51.100.30")
	require.Equal(t, http.StatusOK, logResp.Code)
	require.Equal(t, int32(1), mailMock.lastListLogs.GetCurrent())
	require.Equal(t, int32(20), mailMock.lastListLogs.GetSize())
	require.Equal(t, "auth.login_code", mailMock.lastListLogs.GetSceneCode())
	require.Equal(t, "SENT", mailMock.lastListLogs.GetSendStatus())
}
