// Package test 验证 Gateway -> gRPC -> System(SettingsService) 端到端统一系统设置中心契约、权限隔离、错误码透传、缓存失效与公开站点配置脱敏。
package test

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	systestkit "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestGateway_SystemSettingsCenter_EndToEndWithRealSystem(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "settings-center.db")), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	// 借用嵌入式 System 初始化基础系统表，再补充设置文档表与审计表
	_, err = systestkit.NewEmbeddedSystemServer(db, nil)
	require.NoError(t, err)
	require.NoError(t, db.Exec(`
CREATE TABLE IF NOT EXISTS blade_setting_audit (
	id integer primary key,
	setting_key text not null,
	storage_key text not null,
	param_id integer not null default 0,
	before_source text not null,
	before_value text not null default '',
	after_source text not null,
	after_value text not null default '',
	before_version integer not null default 0,
	after_version integer not null,
	operator_user_id integer not null default 0,
	operator_dept_id integer not null default 0,
	operator_account text not null default '',
	trace_id text not null default '',
	tenant_id text not null default '000000',
	create_time datetime not null
)`).Error)
	require.NoError(t, db.Exec(`
CREATE TABLE IF NOT EXISTS blade_system_setting_doc (
	id integer primary key,
	group_key text not null,
	payload_json text not null,
	lock_version integer not null default 1,
	tenant_id text not null default '000000',
	create_user integer not null default 0,
	create_dept integer not null default 0,
	create_time datetime not null,
	update_user integer not null default 0,
	update_time datetime not null,
	status integer not null default 1,
	is_deleted integer not null default 0
)`).Error)

	// 种子租户（100001 活跃、100003 冻结）、角色、权限菜单与用户
	now := time.Now().UTC().Format("2006-01-02 15:04:05")
	require.NoError(t, db.Exec(`INSERT INTO blade_tenant (id,tenant_id,tenant_name,status,is_deleted,create_time,update_time) VALUES
		(101,'100001','活跃租户',1,0,?,?),
		(103,'100003','冻结租户',2,0,?,?)`, now, now, now, now).Error)

	require.NoError(t, db.Exec(`INSERT INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,status,is_deleted,create_time,update_time) VALUES
		(501,'100001','设置全权管理员','settings_admin',1,1,0,?,?),
		(502,'100001','认证设置专员','auth_only',1,1,0,?,?),
		(503,'100001','通用设置只读员','general_ro',1,1,0,?,?)`, now, now, now, now, now, now).Error)

	perms := []string{
		authv1.PermissionSettingsView, authv1.PermissionSettingsEdit,
		commercev1.PermissionSettingsView, commercev1.PermissionSettingsEdit,
		commercev1.PermissionPaymentSettingsView, commercev1.PermissionPaymentSettingsEdit,
		commercev1.PermissionPromoView, commercev1.PermissionPromoEdit,
		vpnv1.PermissionSettingsView, vpnv1.PermissionSettingsEdit,
		"system:settings:general:view", "system:settings:general:edit",
		"system:settings:legal:view", "system:settings:legal:edit",
		"system:settings:security:view", "system:settings:security:edit",
	}
	for i, act := range perms {
		mid := 700 + int64(i)
		require.NoError(t, db.Exec(`INSERT INTO blade_menu (id,parent_id,code,name,category,action,status,is_deleted,create_time,update_time) VALUES (?,0,?,?,2,?,1,0,?,?)`,
			mid, "perm_"+act, act, act, now, now).Error)
		require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id,role_id,menu_id) VALUES (?,501,?)`, 1700+int64(i), mid).Error)
		if act == authv1.PermissionSettingsView || act == authv1.PermissionSettingsEdit {
			require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id,role_id,menu_id) VALUES (?,502,?)`, 2700+int64(i), mid).Error)
		}
		if act == "system:settings:general:view" {
			require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id,role_id,menu_id) VALUES (?,503,?)`, 3700+int64(i), mid).Error)
		}
	}

	require.NoError(t, db.Exec(`INSERT INTO blade_user (id,tenant_id,account,password,name,role_id,status,is_deleted,create_time,update_time) VALUES
		(1001,'100001','sys_admin','hash','全权管理员','501',1,0,?,?),
		(1002,'100001','auth_mgr','hash','认证专员','502',1,0,?,?),
		(1003,'100001','gen_ro','hash','通用只读员','503',1,0,?,?)`, now, now, now, now, now, now).Error)

	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

	sysSrv, err := systestkit.NewSystemServerWithSettings(systestkit.RuntimeSettingsServerOptions{
		DB:       db,
		Redis:    rds,
		CacheTTL: 15 * time.Second,
	})
	require.NoError(t, err)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := pkgrpc.NewServer()
	systemv1.RegisterSystemServiceServer(grpcServer, sysSrv)
	settingsv1.RegisterSettingsServiceServer(grpcServer, sysSrv)
	t.Cleanup(func() { grpcServer.Stop(); _ = lis.Close() })
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	cfg := config.Config{
		Auth: config.AuthConfig{AccessSecret: "e2e-settings-center-secret-32bytes"},
	}
	cfg.RestConf = rest.RestConf{Host: "127.0.0.1", Port: 0}
	cfg.RestConf.Middlewares.Log = false
	enabled := false
	cfg.MQ.Enabled = &enabled
	svcCtx := svc.NewServiceContext(cfg)
	svcCtx.SystemClient = systemv1.NewSystemServiceClient(conn)
	svcCtx.SettingsClient = settingsv1.NewSettingsServiceClient(conn)
	t.Cleanup(svcCtx.Close)

	web := rest.MustNewServer(cfg.RestConf)
	t.Cleanup(web.Stop)
	handler.RegisterHandlers(web, svcCtx)

	doReq := func(method, target, body string, uid int64, roleID, roleName string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		if uid > 0 {
			tok, tokErr := svcCtx.JWTHandler.GenerateToken(jwt.TokenPayload{
				TenantID: "100001",
				UserID:   uid,
				RoleID:   roleID,
				RoleName: roleName,
			})
			require.NoError(t, tokErr)
			req.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
			req.Header.Set(tenant.HeaderTenantID, "100001")
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		web.ServeHTTP(w, req)
		return w
	}

	// 1. 认证专员(1002) 查询 /blade-settings/features 仅看到 auth 域 3 项，不能修改 vpn 开关
	wAuthList := doReq(http.MethodGet, "/blade-settings/features?mode=cached", "", 1002, "502", "auth_only")
	require.Equal(t, http.StatusOK, wAuthList.Code)
	require.Equal(t, "no-store", wAuthList.Header().Get("Cache-Control"))
	var authFeaturesResp response.Response[struct {
		Items []struct {
			Key     string `json:"key"`
			Domain  string `json:"domain"`
			CanEdit bool   `json:"canEdit"`
		} `json:"items"`
	}]
	require.NoError(t, json.Unmarshal(wAuthList.Body.Bytes(), &authFeaturesResp))
	require.True(t, authFeaturesResp.Success)
	require.Len(t, authFeaturesResp.Data.Items, 3)
	for _, it := range authFeaturesResp.Data.Items {
		require.Equal(t, "auth", it.Domain)
		require.True(t, it.CanEdit)
	}

	// 跨权限越权更新 VPN 开关返回 403
	wCross := doReq(http.MethodPost, "/blade-settings/features/item", `{"key":"vpn.subscription.operator_grant_enabled","enabled":false,"expectedVersion":0}`, 1002, "502", "auth_only")
	require.Equal(t, http.StatusForbidden, wCross.Code)

	// 2. 认证专员开启 auth.register.enabled（version 0 -> 1），重复用 expectedVersion=0 触发 48302 冲突
	wEnableReg := doReq(http.MethodPost, "/blade-settings/features/item", `{"key":"auth.register.enabled","enabled":true,"expectedVersion":0}`, 1002, "502", "auth_only")
	require.Equal(t, http.StatusOK, wEnableReg.Code)
	require.Equal(t, "no-store", wEnableReg.Header().Get("Cache-Control"))
	var regUpdResp response.Response[struct {
		Key     string `json:"key"`
		Enabled bool   `json:"enabled"`
		Version int64  `json:"version"`
		Source  string `json:"source"`
	}]
	require.NoError(t, json.Unmarshal(wEnableReg.Body.Bytes(), &regUpdResp))
	require.True(t, regUpdResp.Success)
	require.True(t, regUpdResp.Data.Enabled)
	require.Equal(t, int64(1), regUpdResp.Data.Version)
	require.Equal(t, "tenant", regUpdResp.Data.Source)

	wConflict := doReq(http.MethodPost, "/blade-settings/features/item", `{"key":"auth.register.enabled","enabled":false,"expectedVersion":0}`, 1002, "502", "auth_only")
	var conflictResp response.Response[any]
	require.NoError(t, json.Unmarshal(wConflict.Body.Bytes(), &conflictResp))
	require.Equal(t, xerr.SettingsConflict, conflictResp.Code)

	// 3. 通用只读员(1003) 读 general 成功，读 legal 被 System 403 拒绝，写 general 被网关 403 拒绝
	wGenRO := doReq(http.MethodGet, "/blade-settings/doc/general", "", 1003, "503", "general_ro")
	require.Equal(t, http.StatusOK, wGenRO.Code)
	require.Equal(t, "no-store", wGenRO.Header().Get("Cache-Control"))
	var genDocResp response.Response[struct {
		Group   string `json:"group"`
		Version string `json:"version"`
		General struct {
			SiteName string `json:"siteName"`
		} `json:"general"`
	}]
	require.NoError(t, json.Unmarshal(wGenRO.Body.Bytes(), &genDocResp))
	require.True(t, genDocResp.Success)
	require.Equal(t, "staratlas", genDocResp.Data.General.SiteName)

	wLegalDenied := doReq(http.MethodGet, "/blade-settings/doc/legal", "", 1003, "503", "general_ro")
	var legalDeniedResp response.Response[any]
	require.NoError(t, json.Unmarshal(wLegalDenied.Body.Bytes(), &legalDeniedResp))
	require.Equal(t, xerr.Forbidden, legalDeniedResp.Code)

	wGenWriteDenied := doReq(http.MethodPost, "/blade-settings/doc/general", `{"expectedVersion":0,"general":{"siteName":"Hack"}}`, 1003, "503", "general_ro")
	require.Equal(t, http.StatusForbidden, wGenWriteDenied.Code)

	// 4. 全权管理员(1001) 提交非法文档返回 48308，未知文档组返回 48307，合法提交后 48309 冲突并立即失效公开站点缓存
	wUnknownGroup := doReq(http.MethodGet, "/blade-settings/doc/not_exists", "", 1001, "501", "settings_admin")
	var unknownResp response.Response[any]
	require.NoError(t, json.Unmarshal(wUnknownGroup.Body.Bytes(), &unknownResp))
	require.Equal(t, xerr.SettingDocNotFound, unknownResp.Code)

	wInvalidSec := doReq(http.MethodPost, "/blade-settings/doc/auth_security",
		`{"expectedVersion":0,"authSecurity":{"maxLoginAttempts":1,"lockDurationMinutes":15,"passwordMinLength":8}}`, 1001, "501", "settings_admin")
	var invalidSecResp response.Response[any]
	require.NoError(t, json.Unmarshal(wInvalidSec.Body.Bytes(), &invalidSecResp))
	require.Equal(t, xerr.SettingDocInvalid, invalidSecResp.Code)

	// 先匿名读取公开站点配置预热缓存（默认 staratlas, general=0）
	wPubBefore := doReq(http.MethodGet, "/blade-system/public/site-config?tenantId=100001", "", 0, "", "")
	require.Equal(t, http.StatusOK, wPubBefore.Code)
	require.Equal(t, "no-store", wPubBefore.Header().Get("Cache-Control"))
	require.Contains(t, wPubBefore.Body.String(), `"siteName":"staratlas"`)

	// 全权管理员保存通用设置与安全策略
	wSaveGen := doReq(http.MethodPost, "/blade-settings/doc/general",
		`{"expectedVersion":0,"general":{"siteName":"StarAtlas Enterprise","loginHeadline":"欢迎使用企业控制台","loginSubtitle":"统一身份入口","logoUrl":"https://cdn.example.com/logo.png","supportEmail":"ops@example.com","copyright":"© 2026 Enterprise","icpNumber":"京ICP备20260002号","icpUrl":"https://beian.miit.gov.cn/","appearance":{"theme":"dark","colorPrimary":"#4f46e5","sidebarTheme":"dark","layout":"side","contentWidth":"fluid","tag":true,"collapse":false,"search":true}}}`,
		1001, "501", "settings_admin")
	require.Equal(t, http.StatusOK, wSaveGen.Code)
	require.Contains(t, wSaveGen.Body.String(), `"version":"1"`)

	// 过期版本触发 48309
	wDocConflict := doReq(http.MethodPost, "/blade-settings/doc/general",
		`{"expectedVersion":0,"general":{"siteName":"Stale Write","appearance":{"theme":"light","colorPrimary":"#2563eb","sidebarTheme":"auto","layout":"mix","contentWidth":"fixed"}}}`,
		1001, "501", "settings_admin")
	var docConflictResp response.Response[any]
	require.NoError(t, json.Unmarshal(wDocConflict.Body.Bytes(), &docConflictResp))
	require.Equal(t, xerr.SettingDocConflict, docConflictResp.Code)

	// 保存 auth_security（不得出现在公开站点配置响应中）
	wSaveSec := doReq(http.MethodPost, "/blade-settings/doc/auth_security",
		`{"expectedVersion":0,"authSecurity":{"maxLoginAttempts":9,"lockDurationMinutes":45,"passwordMinLength":12}}`,
		1001, "501", "settings_admin")
	require.Equal(t, http.StatusOK, wSaveSec.Code)
	require.Contains(t, wSaveSec.Body.String(), `"maxLoginAttempts":9`)

	// 5. 匿名再次拉取公开站点配置：写后缓存已失效，立即可见新品牌与 docVersions.general="1"，且绝不暴露 auth_security 或内部字段
	wPubAfter := doReq(http.MethodGet, "/blade-system/public/site-config?tenantId=100001", "", 0, "", "")
	require.Equal(t, http.StatusOK, wPubAfter.Code)
	pubBody := wPubAfter.Body.String()
	require.Contains(t, pubBody, `"siteName":"StarAtlas Enterprise"`)
	require.Contains(t, pubBody, `"colorPrimary":"#4f46e5"`)
	require.Contains(t, pubBody, `"general":"1"`)
	for _, forbidden := range []string{"maxLoginAttempts", "lockDurationMinutes", "passwordMinLength", "authSecurity", "updatedBy"} {
		require.NotContains(t, pubBody, forbidden)
	}

	// 冻结租户 100003 返回安全默认值
	wPubFrozen := doReq(http.MethodGet, "/blade-system/public/site-config?tenantId=100003", "", 0, "", "")
	require.Equal(t, http.StatusOK, wPubFrozen.Code)
	require.Contains(t, wPubFrozen.Body.String(), `"siteName":"staratlas"`)

	// 6. 旧分域路由保持同源与向后兼容
	for _, legacyPath := range []string{
		"/blade-auth/settings/list",
		"/blade-vpn/settings/list",
		"/blade-commerce/settings/list",
		"/blade-commerce/promo/settings/list",
	} {
		wLegacy := doReq(http.MethodGet, legacyPath, "", 1001, "501", "settings_admin")
		require.Equal(t, http.StatusOK, wLegacy.Code, legacyPath)
		require.Equal(t, "no-store", wLegacy.Header().Get("Cache-Control"), legacyPath)
		if legacyPath == "/blade-auth/settings/list" {
			// 与第 2 步经 /blade-settings/features/item 写入的 auth.register.enabled=true 同源
			require.Contains(t, wLegacy.Body.String(), `"key":"auth.register.enabled"`)
			require.Contains(t, wLegacy.Body.String(), `"enabled":true`)
		}
	}
}
