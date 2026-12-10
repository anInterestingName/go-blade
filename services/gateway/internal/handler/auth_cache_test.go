package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/api/events"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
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

type authCacheSystemMock struct {
	systemv1.SystemServiceClient
	userErr            error
	role               string
	routeButtons       []string
	realtimePerms      []string
	getUserCalls       int
	getUserRoutesCalls int
	lastGetUser        *systemv1.GetUserRequest
}

func (m *authCacheSystemMock) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	m.getUserCalls++
	m.lastGetUser = req
	if m.userErr != nil {
		return nil, m.userErr
	}
	tid := tenant.FromTenant(ctx)
	if claims := jwt.FromClaims(ctx); claims != nil && claims.TenantID != "" {
		tid = claims.TenantID
	}
	role := m.role
	if role == "" {
		role = "staff"
	}
	resp := &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       req.UserId,
			TenantId: tid,
			DeptId:   10,
			RoleId:   "200",
			Status:   1,
			Account:  "cache-user",
			Name:     "Cache User",
		},
		Roles: []string{role},
	}
	if !req.IdentityOnly {
		resp.Permissions = append([]string(nil), m.realtimePerms...)
	}
	return resp, nil
}

func (m *authCacheSystemMock) GetUserRoutes(_ context.Context, _ *systemv1.GetUserRoutesRequest, _ ...grpc.CallOption) (*systemv1.GetUserRoutesResponse, error) {
	m.getUserRoutesCalls++
	return &systemv1.GetUserRoutesResponse{Buttons: append([]string(nil), m.routeButtons...)}, nil
}

func (m *authCacheSystemMock) GrantRoleMenus(_ context.Context, _ *systemv1.GrantRoleMenusRequest, _ ...grpc.CallOption) (*systemv1.GrantRoleMenusResponse, error) {
	return &systemv1.GrantRoleMenusResponse{Success: true}, nil
}

func (m *authCacheSystemMock) GrantRoleDataScope(_ context.Context, _ *systemv1.GrantRoleDataScopeRequest, _ ...grpc.CallOption) (*systemv1.GrantRoleDataScopeResponse, error) {
	return &systemv1.GrantRoleDataScopeResponse{Success: true}, nil
}

func newGatewayCacheServiceContext(t *testing.T, sysMock systemv1.SystemServiceClient, withMQ bool) (*svc.ServiceContext, *miniredis.Miniredis) {
	t.Helper()
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: "node"})
	require.NoError(t, err)

	var broker mq.Broker
	if withMQ {
		broker = mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "handler-cache-test"})
		t.Cleanup(func() { _ = broker.Close(context.Background()) })
	}
	disabled := false
	cfg := config.Config{
		CommerceTenantID: "shop",
		Auth:             config.AuthConfig{AccessSecret: "auth-cache-test-secret-key-32bytes"},
	}
	if !withMQ {
		cfg.MQ.Enabled = &disabled
	}
	var s *svc.ServiceContext
	if withMQ {
		s = svc.NewServiceContext(cfg, broker)
	} else {
		s = svc.NewServiceContext(cfg)
	}
	t.Cleanup(s.Close)
	s.SystemClient = sysMock
	s.CommerceClient = &commerceMock{}
	s.CommercePaymentClient = &paymentClientFixture{}
	s.TokenValidator = commerceValidator{}
	s.AuthMiddleware = nil
	s.AuditRecorder = auditlog.NewMemoryRecorder()
	s.ErrorRecorder = errorlog.NewMemoryRecorder()
	return s, mr
}

func TestGatewayAuthCache_IdentityHit_NegativeCache_AndExactBypass(t *testing.T) {
	sysMock := &authCacheSystemMock{
		role:          "staff",
		routeButtons:  []string{"commerce:catalog:view"},
		realtimePerms: []string{"commerce:payment:settings:view"},
	}
	s, mr := newGatewayCacheServiceContext(t, sysMock, true)

	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)

	// 1. !exact 路由命中 UserIdentityCache 与 PermCache：两次请求仅触发 1 次 GetUser 与 1 次 GetUserRoutes
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/blade-commerce/category/list", nil)
		req.Header.Set("Blade-Auth", "buyer")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	}
	require.Equal(t, 1, sysMock.getUserCalls, "UserIdentityCache 命中后第二次请求不得重复调用 GetUser")
	require.Equal(t, 1, sysMock.getUserRoutesCalls, "PermCache 命中后第二次请求不得重复调用 GetUserRoutes")

	// 2. exact == true 路由必须绕过 UserIdentityCache，每次直连 SystemClient.GetUser(IdentityOnly=false)
	sysMock.getUserCalls = 0
	sysMock.role = "administrator"
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, commercePaymentPath+"/settings", nil)
		req.Header.Set("Blade-Auth", "buyer")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	}
	require.Equal(t, 2, sysMock.getUserCalls, "exact=true 必须保持直连 GetUser")
	require.NotNil(t, sysMock.lastGetUser)
	require.False(t, sysMock.lastGetUser.IdentityOnly)

	// 3. codes.NotFound 映射为 cache.ErrNotFound 并触发 15s 负缓存
	require.NoError(t, s.UserIdentityCache.InvalidateScope(context.Background(), "shop"))
	sysMock.getUserCalls = 0
	sysMock.userErr = status.Error(codes.NotFound, "user deleted")
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/blade-commerce/category/list", nil)
		req.Header.Set("Blade-Auth", "buyer")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	}
	require.Equal(t, 1, sysMock.getUserCalls, "NotFound 负缓存生效期间第二次请求不得再次回源 GetUser")

	// 负缓存 TTL 约 15s（±10% 抖动），快进 20s 后负缓存过期重新回源
	mr.FastForward(20 * time.Second)
	sysMock.userErr = nil
	sysMock.role = "staff"
	reqAfterNeg := httptest.NewRequest(http.MethodGet, "/blade-commerce/category/list", nil)
	reqAfterNeg.Header.Set("Blade-Auth", "buyer")
	wAfterNeg := httptest.NewRecorder()
	server.ServeHTTP(wAfterNeg, reqAfterNeg)
	require.Equal(t, http.StatusOK, wAfterNeg.Code)
	require.Equal(t, 2, sysMock.getUserCalls)
}

func TestGatewayAuthCache_NilCachesWithoutMQ_KeepDirectRPC(t *testing.T) {
	sysMock := &authCacheSystemMock{
		role:         "staff",
		routeButtons: []string{"commerce:catalog:view"},
	}
	s, _ := newGatewayCacheServiceContext(t, sysMock, false)
	require.Nil(t, s.PermCache)
	require.Nil(t, s.UserIdentityCache)

	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/blade-commerce/category/list", nil)
		req.Header.Set("Blade-Auth", "buyer")
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	}
	require.Equal(t, 2, sysMock.getUserCalls)
	require.Equal(t, 2, sysMock.getUserRoutesCalls)
}

func TestSystemHandler_GrantRoleInvalidation_TenantScopedAndFallbackAll(t *testing.T) {
	sysMock := &authCacheSystemMock{}
	s, _ := newGatewayCacheServiceContext(t, sysMock, true)
	ctx := context.Background()

	seed := func() {
		_, err := s.PermCache.GetOrLoadInScope(ctx, "100001", "10:20", time.Minute, func(context.Context) ([]string, error) {
			return []string{"role:add"}, nil
		})
		require.NoError(t, err)
		_, err = s.PermCache.GetOrLoadInScope(ctx, "000000", "1:1", time.Minute, func(context.Context) ([]string, error) {
			return []string{"*"}, nil
		})
		require.NoError(t, err)
		_, err = s.UserIdentityCache.GetOrLoadInScopeWithGeneration(ctx, "100001", "10", time.Minute, func(context.Context) (svc.UserIdentitySnapshot, error) {
			return svc.UserIdentitySnapshot{ID: 10, TenantID: "100001", Status: 1}, nil
		})
		require.NoError(t, err)
		_, err = s.UserIdentityCache.GetOrLoadInScopeWithGeneration(ctx, "000000", "1", time.Minute, func(context.Context) (svc.UserIdentitySnapshot, error) {
			return svc.UserIdentitySnapshot{ID: 1, TenantID: "000000", Status: 1}, nil
		})
		require.NoError(t, err)
	}

	// 1. handleGrantRoleMenus 带租户上下文：仅失效租户 100001，保留 000000
	seed()
	bodyMenus, _ := json.Marshal(map[string]any{"role_ids": []string{"20"}, "menu_ids": []string{"30"}})
	reqMenus := httptest.NewRequest(http.MethodPost, "/blade-system/role/grant", bytes.NewReader(bodyMenus))
	reqMenus = reqMenus.WithContext(jwt.WithClaims(tenant.WithTenant(reqMenus.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 1}))
	wMenus := httptest.NewRecorder()
	handleGrantRoleMenus(s)(wMenus, reqMenus)
	require.Equal(t, http.StatusOK, wMenus.Code)

	_, hitPerm100001, err := s.PermCache.GetInScope(ctx, "100001", "10:20")
	require.NoError(t, err)
	assert.False(t, hitPerm100001)
	_, hitID100001, err := s.UserIdentityCache.GetInScope(ctx, "100001", "10")
	require.NoError(t, err)
	assert.False(t, hitID100001)
	_, hitPerm000000, err := s.PermCache.GetInScope(ctx, "000000", "1:1")
	require.NoError(t, err)
	assert.True(t, hitPerm000000)
	_, hitID000000, err := s.UserIdentityCache.GetInScope(ctx, "000000", "1")
	require.NoError(t, err)
	assert.True(t, hitID000000)

	// 2. handleGrantRoleDataScope 带租户上下文：仅失效租户 100001，保留 000000
	seed()
	bodyDS, _ := json.Marshal(map[string]any{"role_id": "20", "data_scope_type": 1})
	reqDS := httptest.NewRequest(http.MethodPost, "/blade-system/role/grant-data-scope", bytes.NewReader(bodyDS))
	reqDS = reqDS.WithContext(tenant.WithTenant(reqDS.Context(), "100001"))
	wDS := httptest.NewRecorder()
	handleGrantRoleDataScope(s)(wDS, reqDS)
	require.Equal(t, http.StatusOK, wDS.Code)

	_, hitPerm100001, _ = s.PermCache.GetInScope(ctx, "100001", "10:20")
	assert.False(t, hitPerm100001)
	_, hitID100001, _ = s.UserIdentityCache.GetInScope(ctx, "100001", "10")
	assert.False(t, hitID100001)
	_, hitPerm000000, _ = s.PermCache.GetInScope(ctx, "000000", "1:1")
	assert.True(t, hitPerm000000)

	// 3. tenantID == "" 时回退 InvalidateAll
	reqMenusNoTenant := httptest.NewRequest(http.MethodPost, "/blade-system/role/grant", bytes.NewReader(bodyMenus))
	wMenusNoTenant := httptest.NewRecorder()
	handleGrantRoleMenus(s)(wMenusNoTenant, reqMenusNoTenant)
	require.Equal(t, http.StatusOK, wMenusNoTenant.Code)

	_, hitPerm000000, _ = s.PermCache.GetInScope(ctx, "000000", "1:1")
	assert.False(t, hitPerm000000)
	_, hitID000000, _ = s.UserIdentityCache.GetInScope(ctx, "000000", "1")
	assert.False(t, hitID000000)
}

func TestEnsurePermissions_CachesIdentityAndUsesCacheErrNotFound(t *testing.T) {
	sysMock := &authCacheSystemMock{
		role:         "staff",
		routeButtons: []string{"commerce:catalog:view"},
	}
	s, _ := newGatewayCacheServiceContext(t, sysMock, true)
	rt := NewContractRuntime(s)
	baseCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{
		TenantID: "shop",
		UserID:   7,
	})

	_, err := rt.ensurePermissions(baseCtx, false)
	require.NoError(t, err)
	require.Equal(t, 1, sysMock.getUserCalls)
	require.Equal(t, 1, sysMock.getUserRoutesCalls)

	// 第二次调用直接命中 UserIdentityCache 与 PermCache
	_, err = rt.ensurePermissions(baseCtx, false)
	require.NoError(t, err)
	require.Equal(t, 1, sysMock.getUserCalls)
	require.Equal(t, 1, sysMock.getUserRoutesCalls)

	// 负缓存命中返回 ErrNotFound 映射的 Forbidden，且不重复调用 GetUser
	require.NoError(t, s.UserIdentityCache.InvalidateScope(context.Background(), "shop"))
	sysMock.userErr = status.Error(codes.NotFound, "missing")
	_, err = rt.ensurePermissions(baseCtx, false)
	require.Error(t, err)
	require.Equal(t, 2, sysMock.getUserCalls)

	_, err = rt.ensurePermissions(baseCtx, false)
	require.Error(t, err)
	require.Equal(t, 2, sysMock.getUserCalls)
	_ = cache.ErrNotFound
}

func TestEnsurePermissions_UnknownErrorReturns503WithoutNegativeCache(t *testing.T) {
	sysMock := &authCacheSystemMock{
		role:         "staff",
		routeButtons: []string{"commerce:catalog:view"},
		userErr:      status.Error(codes.Unknown, "unmapped ErrNotFound"),
	}
	s, _ := newGatewayCacheServiceContext(t, sysMock, true)
	claims := &jwt.BladeClaims{
		TenantID: "shop",
		UserID:   88,
	}
	baseCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), claims)

	for i := 0; i < 2; i++ {
		_, httpCode, codeErr := resolveIdentityAndPermissions(baseCtx, s, claims, false)
		require.NotNil(t, codeErr)
		require.Equal(t, http.StatusServiceUnavailable, httpCode)
	}
	require.Equal(t, 2, sysMock.getUserCalls, "codes.Unknown 严禁写入负缓存，应返回 503 且每次重新回源")
}

func TestRBACSubscriber_UpdateUserInfo_SkipsPermCacheAndInvalidatesSingleUser(t *testing.T) {
	sysMock := &authCacheSystemMock{}
	s, _ := newGatewayCacheServiceContext(t, sysMock, true)
	ctx := context.Background()

	_, err := s.PermCache.GetOrLoadInScope(ctx, "100001", "10:20", time.Minute, func(context.Context) ([]string, error) {
		return []string{"role:add"}, nil
	})
	require.NoError(t, err)
	_, err = s.UserIdentityCache.GetOrLoadInScopeWithGeneration(ctx, "100001", "10", time.Minute, func(context.Context) (svc.UserIdentitySnapshot, error) {
		return svc.UserIdentitySnapshot{ID: 10, TenantID: "100001", Status: 1}, nil
	})
	require.NoError(t, err)
	_, err = s.UserIdentityCache.GetOrLoadInScopeWithGeneration(ctx, "100001", "11", time.Minute, func(context.Context) (svc.UserIdentitySnapshot, error) {
		return svc.UserIdentitySnapshot{ID: 11, TenantID: "100001", Status: 1}, nil
	})
	require.NoError(t, err)

	require.NoError(t, s.MQBroker.Publish(ctx, events.TopicRBACChanged, events.RBACChangedEvent{
		TenantID: "100001",
		Action:   "update_user_info",
		UserIDs:  []int64{10},
	}))

	require.Eventually(t, func() bool {
		_, hit10, _ := s.UserIdentityCache.GetInScope(ctx, "100001", "10")
		return !hit10
	}, 2*time.Second, 10*time.Millisecond)

	_, hit11, err := s.UserIdentityCache.GetInScope(ctx, "100001", "11")
	require.NoError(t, err)
	assert.True(t, hit11, "单用户 update_user_info 不得误删同租户其他用户的身份缓存")

	_, hitPerm, err := s.PermCache.GetInScope(ctx, "100001", "10:20")
	require.NoError(t, err)
	assert.True(t, hitPerm, "资料更新事件不得失效角色权限 PermCache")
}
