package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type vpnPlanSystem struct {
	systemv1.SystemServiceClient
}

func (vpnPlanSystem) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	permissions := []string{v1.PermissionPlanView, "*:*:*"}
	if req.GetUserId() == 7 {
		permissions = append(permissions, v1.PermissionPlanCreate, v1.PermissionPlanEdit, v1.PermissionPlanPublish)
	}
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{Id: req.GetUserId(), TenantId: tenant.FromTenant(ctx), Status: 1}, Permissions: permissions,
	}, nil
}

type vpnPlanMock struct {
	v1.VPNServiceClient
	create          *v1.CreatePlanRequest
	edit            *v1.SavePlanDraftRequest
	publish         *v1.PlanRevisionRequest
	list            *v1.ListPlanVersionsRequest
	listPlansErr    error
	getPlanErr      error
	listVersionsErr error
	lastList        *v1.ListPlansRequest
	lastInbounds    *v1.PlanIDRequest
}

func (m *vpnPlanMock) ListPlanInboundOptions(_ context.Context, in *v1.PlanIDRequest, _ ...grpc.CallOption) (*v1.PlanInboundOptions, error) {
	m.lastInbounds = in
	return &v1.PlanInboundOptions{Panels: []*v1.PlanInboundPanel{{
		Name: "HK", Synced: true, Scope: &v1.PlanInboundScope{PanelId: 9223372036854775806, Protocol: "vless",
			Nodes: []*v1.PlanInboundNode{{Id: 9223372036854775805, Tag: "香港"}}},
	}}}, nil
}

func (m *vpnPlanMock) ListPlans(_ context.Context, in *v1.ListPlansRequest, _ ...grpc.CallOption) (*v1.ListPlansResponse, error) {
	m.lastList = in
	if m.listPlansErr != nil {
		return nil, m.listPlansErr
	}
	return &v1.ListPlansResponse{
		Current: in.GetCurrent(),
		Size:    in.GetSize(),
		Total:   1,
		StatusCounts: &v1.PlanStatusCounts{
			All:       4,
			Published: 2,
			HasDraft:  1,
			Retired:   1,
		},
		Records: []*v1.PlanView{{
			Id:       9223372036854775807,
			Code:     "hk-30",
			State:    "published",
			Revision: 2,
			Tier:     10,
			Published: &v1.PlanVersion{
				Id:          9223372036854775806,
				Number:      1,
				PublishedAt: "2026-12-03T10:00:00Z",
				Terms:       &v1.PlanTerms{Name: "HK 套餐", DurationDays: 30, QuotaBytes: 107374182400, PoolKey: "hk", Tier: 10},
			},
		}},
	}, nil
}

func (m *vpnPlanMock) GetPlan(_ context.Context, in *v1.PlanIDRequest, _ ...grpc.CallOption) (*v1.PlanView, error) {
	if m.getPlanErr != nil {
		return nil, m.getPlanErr
	}
	return &v1.PlanView{
		Id:       in.GetId(),
		Code:     "hk-30",
		State:    "published",
		Revision: 2,
		Tier:     10,
	}, nil
}

func (m *vpnPlanMock) CreatePlan(_ context.Context, in *v1.CreatePlanRequest, _ ...grpc.CallOption) (*v1.PlanView, error) {
	m.create = in
	return &v1.PlanView{Id: 9223372036854775807, Code: in.Code, State: "draft", Revision: 1, Tier: in.GetTerms().GetTier(),
		Draft: &v1.PlanVersion{Id: 9223372036854775806, Number: 1, Terms: in.Terms}}, nil
}

func (m *vpnPlanMock) SavePlanDraft(_ context.Context, in *v1.SavePlanDraftRequest, _ ...grpc.CallOption) (*v1.PlanView, error) {
	m.edit = in
	return nil, status.Error(codes.Aborted, "套餐已变化，请刷新后重试")
}

func (m *vpnPlanMock) PublishPlan(_ context.Context, in *v1.PlanRevisionRequest, _ ...grpc.CallOption) (*v1.PlanView, error) {
	m.publish = in
	return &v1.PlanView{Id: in.Id, State: "published", Revision: in.Revision + 1}, nil
}

func (m *vpnPlanMock) ListPlanVersions(_ context.Context, in *v1.ListPlanVersionsRequest, _ ...grpc.CallOption) (*v1.ListPlanVersionsResponse, error) {
	m.list = in
	if m.listVersionsErr != nil {
		return nil, m.listVersionsErr
	}
	return &v1.ListPlanVersionsResponse{Current: in.Current, Size: in.Size}, nil
}

// TestVPNPlanRoutes 验证逐动作权限、租户防注入和前端整数精度。
func TestVPNPlanRoutes(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-plan-test-secret"}})
	t.Cleanup(s.Close)
	s.SystemClient = vpnPlanSystem{}
	mock := &vpnPlanMock{}
	s.VPNClient = mock
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	call := func(verb, path, body string, userID int64) *httptest.ResponseRecorder {
		r := httptest.NewRequest(verb, vpnPlansPath+path, strings.NewReader(body))
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: userID})
		require.NoError(t, err)
		r.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		r.Header.Set("Blade-Tenant-Id", "100001")
		out := httptest.NewRecorder()
		web.ServeHTTP(out, r)
		return out
	}
	const form = `"name":"HK 套餐","durationDays":30,"quotaBytes":"9223372036854775807","poolKey":"hk"`
	const create = `{"code":"hk-30",` + form + `}`
	const revision = `"id":"9223372036854775807","revision":"1"`
	require.Equal(t, http.StatusForbidden, call(http.MethodPost, "/create", create, 8).Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodPost, "/retire", "{"+revision+"}", 7).Code)
	require.Contains(t, call(http.MethodPost, "/create", strings.Replace(create, "{", `{"tenantId":"000000",`, 1), 7).Body.String(), `"success":false`)
	require.Contains(t, call(http.MethodPost, "/create", strings.Replace(create, `"9223372036854775807"`, `9223372036854775807`, 1), 7).Body.String(), `"success":false`)
	require.Nil(t, mock.create)
	out := call(http.MethodPost, "/create", create, 7)
	require.NotNil(t, mock.create, out.Body.String())
	require.EqualValues(t, 9223372036854775807, mock.create.GetTerms().GetQuotaBytes())
	require.Contains(t, out.Body.String(), `"quotaBytes":"9223372036854775807"`)
	require.Contains(t, out.Body.String(), `"id":"9223372036854775806"`)
	require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
	out = call(http.MethodPost, "/create", strings.Replace(create, `,"poolKey":"hk"`, `,"poolKey":"hk","tier":1000000`, 1), 7)
	require.Contains(t, out.Body.String(), `"success":true`)
	require.EqualValues(t, 1000000, mock.create.GetTerms().GetTier())
	require.Contains(t, out.Body.String(), `"tier":1000000`)
	out = call(http.MethodPost, "/create", strings.Replace(create, `,"poolKey":"hk"`, `,"poolKey":"hk","tier":1000001`, 1), 7)
	require.Contains(t, out.Body.String(), `"success":false`)
	out = call(http.MethodPost, "/create", strings.Replace(create, `,"poolKey":"hk"`, "", 1), 7)
	require.Contains(t, out.Body.String(), `"success":true`)
	require.Empty(t, mock.create.GetTerms().GetPoolKey())
	const selection = `"inboundSelection":{"panelId":"9223372036854775806","inboundIds":["9223372036854775805"]}`
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, "/inbound-options?id=9223372036854775807", "", 8).Code)
	require.Nil(t, mock.lastInbounds)
	out = call(http.MethodGet, "/inbound-options?id=9223372036854775807", "", 7)
	require.EqualValues(t, 9223372036854775807, mock.lastInbounds.GetId())
	require.Contains(t, out.Body.String(), `"panelId":"9223372036854775806"`)
	require.Contains(t, out.Body.String(), `"id":"9223372036854775805"`)
	out = call(http.MethodPost, "/draft", "{"+revision+","+form+","+selection+"}", 7)
	require.NotNil(t, mock.edit, out.Body.String())
	require.EqualValues(t, 9223372036854775806, mock.edit.GetInboundSelection().GetPanelId())
	require.Equal(t, []int64{9223372036854775805}, mock.edit.GetInboundSelection().GetInboundIds())
	require.Contains(t, out.Body.String(), "套餐已变化，请刷新后重试")
	out = call(http.MethodPost, "/publish", "{"+revision+"}", 7)
	require.NotNil(t, mock.publish, out.Body.String())
	require.Contains(t, out.Body.String(), `"revision":"2"`)
	require.Contains(t, call(http.MethodGet, "/versions?id=1&id=2", "", 8).Body.String(), `"success":false`)
	require.Nil(t, mock.list)
	out = call(http.MethodGet, "/versions?id=9223372036854775807&current=2&size=20", "", 8)
	require.NotNil(t, mock.list, out.Body.String())
	require.EqualValues(t, 9223372036854775807, mock.list.GetId())
	require.EqualValues(t, 2, mock.list.GetCurrent())
	require.Contains(t, out.Body.String(), `"records":[]`)
}

// TestVPNPlanRoutes_QueryErrorMappingAndVO 验证 ListPlans/GetPlan/ListPlanVersions 的错误映射、扁平 VO 与严格查询校验。
func TestVPNPlanRoutes_QueryErrorMappingAndVO(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-plan-err-secret-32ch"}})
	t.Cleanup(s.Close)
	s.SystemClient = vpnPlanSystem{}
	mock := &vpnPlanMock{}
	s.VPNClient = mock
	failures := errorlog.NewMemoryRecorder()
	s.AuditRecorder, s.ErrorRecorder = auditlog.NewMemoryRecorder(), failures
	s.AuditPipeline, s.ErrorPipeline = nil, nil

	webConf := rest.RestConf{Host: "127.0.0.1", Port: 0}
	webConf.Middlewares.Log = false
	web := rest.MustNewServer(webConf)
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)

	call := func(path string) (int, gatewayJSONEnvelope, string, http.Header) {
		r := httptest.NewRequest(http.MethodGet, vpnPlansPath+path, nil)
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: 8})
		require.NoError(t, err)
		r.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		r.Header.Set("Blade-Tenant-Id", "100001")
		out := httptest.NewRecorder()
		web.ServeHTTP(out, r)
		return out.Code, decodeEnvelope(t, out), out.Body.String(), out.Header()
	}

	// 1. Happy paths: ListPlans & GetPlan VO 扁平字段（含 string ID/revision/quotaBytes 与筛选参数/statusCounts）
	code, env, raw, hdr := call("/list?current=1&size=10&keyword=hk&status=published")
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "no-store", hdr.Get("Cache-Control"))
	require.True(t, env.Success)
	require.Equal(t, "hk", mock.lastList.GetKeyword())
	require.Equal(t, "published", mock.lastList.GetStatus())
	require.Contains(t, raw, `"statusCounts":{"all":4,"published":2,"hasDraft":1,"retired":1}`)
	require.Contains(t, raw, `"id":"9223372036854775807"`)
	require.Contains(t, raw, `"revision":"2"`)
	require.Contains(t, raw, `"quotaBytes":"107374182400"`)

	code, env, raw, _ = call("/detail?id=9223372036854775807")
	require.Equal(t, http.StatusOK, code)
	require.True(t, env.Success)
	require.Contains(t, raw, `"id":"9223372036854775807"`)
	require.Contains(t, raw, `"revision":"2"`)

	// 2. 无效查询参数与非规范 ID（含前导零、+号、未知查询参数）
	for _, bad := range []string{"/list?tenantId=000000", "/detail?id=01", "/detail?id=+1", "/versions?id=0"} {
		code, env, _, _ = call(bad)
		require.Equal(t, http.StatusOK, code)
		require.False(t, env.Success)
		require.Equal(t, 400, env.Code)
	}

	// 3. ListPlans / GetPlan / ListPlanVersions gRPC Unavailable & DeadlineExceeded -> 503，不触发 errorRecorder
	for _, tc := range []struct {
		name   string
		rpcErr error
	}{
		{"unavailable", status.Error(codes.Unavailable, "db down")},
		{"deadline_exceeded", status.Error(codes.DeadlineExceeded, "timeout")},
	} {
		t.Run("list_plans_"+tc.name, func(t *testing.T) {
			mock.listPlansErr = tc.rpcErr
			code, env, _, _ := call("/list")
			require.Equal(t, http.StatusOK, code)
			require.False(t, env.Success)
			require.Equal(t, 503, env.Code)
			require.Equal(t, "VPN 套餐目录暂不可用", env.Msg)
			require.Empty(t, failures.Entries())
		})
		t.Run("get_plan_"+tc.name, func(t *testing.T) {
			mock.getPlanErr = tc.rpcErr
			code, env, _, _ := call("/detail?id=100")
			require.Equal(t, http.StatusOK, code)
			require.False(t, env.Success)
			require.Equal(t, 503, env.Code)
			require.Equal(t, "VPN 套餐目录暂不可用", env.Msg)
			require.Empty(t, failures.Entries())
		})
		t.Run("list_versions_"+tc.name, func(t *testing.T) {
			mock.listVersionsErr = tc.rpcErr
			code, env, _, _ := call("/versions?id=100")
			require.Equal(t, http.StatusOK, code)
			require.False(t, env.Success)
			require.Equal(t, 503, env.Code)
			require.Equal(t, "VPN 套餐目录暂不可用", env.Msg)
			require.Empty(t, failures.Entries())
		})
	}
	mock.listPlansErr, mock.getPlanErr, mock.listVersionsErr = nil, nil, nil

	// 4. FailedPrecondition -> 400 原文；NotFound -> 404 原文
	mock.listPlansErr = status.Error(codes.FailedPrecondition, "套餐目录未就绪")
	_, env, _, _ = call("/list")
	require.Equal(t, 400, env.Code)
	require.Equal(t, "套餐目录未就绪", env.Msg)
	mock.listPlansErr = nil

	mock.getPlanErr = status.Error(codes.NotFound, "套餐不存在")
	_, env, _, _ = call("/detail?id=100")
	require.Equal(t, 404, env.Code)
	require.Equal(t, "套餐不存在", env.Msg)
	mock.getPlanErr = nil

	mock.listVersionsErr = status.Error(codes.FailedPrecondition, "套餐状态不允许读取")
	_, env, _, _ = call("/versions?id=100")
	require.Equal(t, 400, env.Code)
	require.Equal(t, "套餐状态不允许读取", env.Msg)
	require.Empty(t, failures.Entries())
}
