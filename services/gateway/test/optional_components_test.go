// Package test 验证无消息队列与无 Redis 时的核心业务及权限一致性。
package test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	authtestkit "github.com/go-blade/services/auth/testkit"
	desktestkit "github.com/go-blade/services/desk/testkit"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TestGateway_WithoutMQ_CoreWritesAndImmediatePermissionRevoke 验证关闭 MQ 后不写 Outbox，权限变更立即作用于下一次 HTTP 请求。
func TestGateway_WithoutMQ_CoreWritesAndImmediatePermissionRevoke(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "without-mq.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	g := newRegressionGatewayWithBroker(t, db, nil)
	require.Nil(t, g.ctx.MQBroker)
	require.Nil(t, g.ctx.PermCache)
	require.Nil(t, g.ctx.UserIdentityCache)
	require.Nil(t, g.ctx.SSEHub)
	_, err = pkgredis.GetRedis()
	require.ErrorIs(t, err, pkgredis.ErrRedisNotInitialized)

	ctx := regressionTenant(t, g, "100001")
	role, err := g.system.SaveRole(ctx, &systemv1.SaveRoleRequest{RoleName: "员工", RoleAlias: "staff"})
	require.NoError(t, err)
	roleID := strconv.FormatInt(role.Id, 10)
	user, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{Account: "staff_without_mq", Name: "员工", RoleId: roleID, Password: "Test#123456"})
	require.NoError(t, err)
	menu, err := g.system.SaveMenu(regressionTenant(t, g, "000000"), &systemv1.SaveMenuRequest{Code: "dept_add_optional", Name: "新增部门", Category: 2, Action: "dept:add"})
	require.NoError(t, err)
	granted, err := g.system.GrantRoleMenus(ctx, &systemv1.GrantRoleMenusRequest{RoleIds: []int64{role.Id}, MenuIds: []int64{menu.Id}})
	require.NoError(t, err)
	require.True(t, granted.Success)
	auth, err := authtestkit.NewEmbeddedAuthServer(db, nil, g.ctx.Config.Auth.AccessSecret)
	require.NoError(t, err)
	captcha, err := pkgcaptcha.GenerateCaptcha(t.Context(), 0)
	require.NoError(t, err)
	loginRequest := &authv1.LoginRequest{TenantId: "100001", Account: "staff_without_mq", Password: "Test#123456", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code}
	login, err := auth.Login(ctx, loginRequest)
	require.NoError(t, err)
	_, err = auth.Login(ctx, loginRequest)
	require.Error(t, err, "本地验证码也必须单次消费")
	refreshRequest := &authv1.RefreshTokenRequest{RefreshToken: login.TokenResult.RefreshToken}
	refreshed, err := auth.RefreshToken(ctx, refreshRequest)
	require.NoError(t, err)
	_, err = auth.RefreshToken(ctx, refreshRequest)
	require.Error(t, err, "本地刷新令牌也必须防重放")
	tokens := refreshed.TokenResult
	request := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"dept_name":"无需队列"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Auth", "bearer "+tokens.AccessToken)
		req.Header.Set(tenant.HeaderTenantID, "100001")
		w := httptest.NewRecorder()
		g.server.ServeHTTP(w, req)
		return w
	}
	first := request("/blade-system/dept/submit")
	var saved response.Response[json.RawMessage]
	decodeRegressionResponse(t, first, &saved)
	require.True(t, saved.Success, first.Body.String())
	_, err = g.system.GrantRoleMenus(ctx, &systemv1.GrantRoleMenusRequest{RoleIds: []int64{role.Id}})
	require.NoError(t, err)
	require.Equal(t, http.StatusForbidden, request("/blade-system/dept/submit").Code, "不等待缓存过期或广播")
	require.NotEmpty(t, g.ctx.AuditRecorder.Entries(), "关闭 MQ 后仍采集本地审计")

	desk, err := desktestkit.NewEmbeddedDeskServer(db, nil)
	require.NoError(t, err)
	notice, err := desk.SaveNotice(ctx, &deskv1.SaveNoticeRequest{Title: "无队列公告", Content: "仍可保存和查询"})
	require.NoError(t, err)
	loaded, err := desk.GetNotice(ctx, &deskv1.GetNoticeRequest{Id: notice.Id})
	require.NoError(t, err)
	require.Equal(t, "无队列公告", loaded.Notice.Title)
	_, err = g.system.DeleteUsers(ctx, &systemv1.DeleteUsersRequest{Ids: []int64{user.Id}})
	require.NoError(t, err)
	_, err = g.system.DeleteRoles(ctx, &systemv1.DeleteRolesRequest{Ids: []int64{role.Id}})
	require.NoError(t, err)
	_, err = g.system.DeleteMenus(regressionTenant(t, g, "000000"), &systemv1.DeleteMenusRequest{Ids: []int64{menu.Id}})
	require.NoError(t, err)
	var pending int64
	require.NoError(t, db.Model(&mq.OutboxRecord{}).Count(&pending).Error)
	require.Zero(t, pending, "已有 Outbox 表不代表启用了事件能力")

	stream := g.request(t, "100001", http.MethodGet, "/blade-desk/notice/stream", "", "")
	var disabled response.Response[json.RawMessage]
	decodeRegressionResponse(t, stream, &disabled)
	require.False(t, disabled.Success)
	require.Equal(t, xerr.ServiceUnavailable, disabled.Code)
	ready := httptest.NewRecorder()
	g.server.ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/healthz/ready", nil))
	require.Equal(t, http.StatusOK, ready.Code, ready.Body.String())
}
