// Package server 验证租户结构化设置文档存储、强类型边界校验、防 XSS、乐观锁冲突、审计落库、缓存失效与公开站点配置脱敏。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/alicebob/miniredis/v2"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type countingSettingDocStore struct {
	inner   *gormSettingDocStore
	reads   atomic.Int32
	updates atomic.Int32
}

func (c *countingSettingDocStore) Read(ctx context.Context, tenantID, group string, cacheMaxAgeSeconds int32) (*settingsv1.SettingDocRecord, error) {
	c.reads.Add(1)
	return c.inner.Read(ctx, tenantID, group, cacheMaxAgeSeconds)
}

func (c *countingSettingDocStore) Update(
	ctx context.Context,
	tenantID string,
	actor settingsActor,
	group string,
	normalizedJSON string,
	expectedVersion int64,
	cacheMaxAgeSeconds int32,
) (settingDocWriteResult, error) {
	c.updates.Add(1)
	return c.inner.Update(ctx, tenantID, actor, group, normalizedJSON, expectedVersion, cacheMaxAgeSeconds)
}

type settingDocFixture struct {
	server  *SystemServer
	db      *gorm.DB
	store   *countingSettingDocStore
	redis   *faultyRedisProxy
	mini    *miniredis.Miniredis
	callers map[string]rpc.ServiceCallerPolicy
}

func setupSettingDocFixture(t *testing.T, opts ...SystemServerOption) *settingDocFixture {
	t.Helper()
	_, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.SettingAudit{}, &model.SystemSettingDoc{}))
	require.NoError(t, db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS uk_system_setting_doc_tenant_group ON blade_system_setting_doc (tenant_id, group_key) WHERE is_deleted = 0`).Error)

	require.NoError(t, db.Create(&[]model.Tenant{
		{ID: 1901, TenantID: "100001", TenantName: "租户一", Status: 1},
		{ID: 1902, TenantID: "100002", TenantName: "租户二", Status: 1},
		{ID: 1903, TenantID: "100003", TenantName: "冻结租户", Status: 2},
	}).Error)

	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&[]model.Role{
		{ID: 1501, TenantID: "100001", RoleName: "全部设置管理员", RoleAlias: "settings_all", Status: 1, DataScopeType: 1},
		{ID: 1502, TenantID: "100001", RoleName: "通用设置只读", RoleAlias: "general_ro", Status: 1, DataScopeType: 1},
		{ID: 1503, TenantID: "100001", RoleName: "通配符角色", RoleAlias: "wildcard_only", Status: 1, DataScopeType: 1},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100002")).Create(&model.Role{
		ID: 1504, TenantID: "100002", RoleName: "租户二设置管理员", RoleAlias: "t2_settings", Status: 1, DataScopeType: 1,
	}).Error)

	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 1601, Code: "settings_general_view", Action: PermissionSettingsGeneralView, Category: 2, Status: 1},
		{ID: 1602, Code: "settings_general_edit", Action: PermissionSettingsGeneralEdit, Category: 2, Status: 1},
		{ID: 1603, Code: "settings_legal_view", Action: PermissionSettingsLegalView, Category: 2, Status: 1},
		{ID: 1604, Code: "settings_legal_edit", Action: PermissionSettingsLegalEdit, Category: 2, Status: 1},
		{ID: 1605, Code: "settings_security_view", Action: PermissionSettingsSecurityView, Category: 2, Status: 1},
		{ID: 1606, Code: "settings_security_edit", Action: PermissionSettingsSecurityEdit, Category: 2, Status: 1},
		{ID: 1607, Code: "wildcard_btn", Action: "*", Category: 2, Status: 1},
	}).Error)

	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 1701, RoleID: 1501, MenuID: 1601},
		{ID: 1702, RoleID: 1501, MenuID: 1602},
		{ID: 1703, RoleID: 1501, MenuID: 1603},
		{ID: 1704, RoleID: 1501, MenuID: 1604},
		{ID: 1705, RoleID: 1501, MenuID: 1605},
		{ID: 1706, RoleID: 1501, MenuID: 1606},
		{ID: 1707, RoleID: 1502, MenuID: 1601},
		{ID: 1708, RoleID: 1503, MenuID: 1607},
		{ID: 1709, RoleID: 1504, MenuID: 1601},
		{ID: 1710, RoleID: 1504, MenuID: 1602},
		{ID: 1711, RoleID: 1504, MenuID: 1603},
		{ID: 1712, RoleID: 1504, MenuID: 1604},
		{ID: 1713, RoleID: 1504, MenuID: 1605},
		{ID: 1714, RoleID: 1504, MenuID: 1606},
	}).Error)

	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&[]model.User{
		{ID: 1100, TenantID: "100001", Account: "doc_admin", Name: "设置管理", RoleID: "1501", Status: 1},
		{ID: 1101, TenantID: "100001", Account: "doc_ro", Name: "通用只读", RoleID: "1502", Status: 1},
		{ID: 1102, TenantID: "100001", Account: "doc_wild", Name: "通配用户", RoleID: "1503", Status: 1},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100002")).Create(&model.User{
		ID: 1200, TenantID: "100002", Account: "t2_doc_admin", Name: "租户二设置管理", RoleID: "1504", Status: 1,
	}).Error)

	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: "node"})
	proxy := &faultyRedisProxy{inner: rds}
	baseStore := newGormSettingDocStore(db)
	counting := &countingSettingDocStore{inner: baseStore}

	callers := map[string]rpc.ServiceCallerPolicy{
		"service-auth": {
			Caller:            "service-auth",
			AllowedNamespaces: map[string]struct{}{"auth": {}},
		},
		"service-vpn": {
			Caller:            "service-vpn",
			AllowedNamespaces: map[string]struct{}{"vpn": {}},
			AllowedTenants:    map[string]struct{}{"100001": {}},
		},
	}

	allOpts := []SystemServerOption{
		WithSettingsCallers(callers),
		WithSettingsRedisStore(proxy),
		WithSettingsCacheTTL(30 * time.Second),
		WithSettingsInvalidationRetry(3, 5*time.Millisecond),
		WithSettingDocStore(counting),
	}
	allOpts = append(allOpts, opts...)
	s := NewSystemServer(&svc.ServiceContext{DB: db}, allOpts...)
	return &settingDocFixture{
		server:  s,
		db:      db,
		store:   counting,
		redis:   proxy,
		mini:    mr,
		callers: callers,
	}
}

func docActorCtx(tenantID string, userID int64, account string) context.Context {
	ctx := tenant.WithTenant(context.Background(), tenantID)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{
		TenantID: tenantID,
		UserID:   userID,
		DeptID:   10,
		Account:  account,
		UserName: account,
	})
	return metadata.NewIncomingContext(ctx, metadata.Pairs(
		rpc.MetadataTenantID, tenantID,
		rpc.MetadataUserID, int64Str(userID),
	))
}

func int64Str(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func assertBizCode(t *testing.T, err error, wantCode int, wantGRPC codes.Code) {
	t.Helper()
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "expected gRPC status error, got %v", err)
	require.Equal(t, wantGRPC, st.Code())
	bizCode, _, parsed := xerr.ParseGrpcBizError(st.Message())
	require.True(t, parsed, "expected encoded BIZ_ERR in %q", st.Message())
	require.Equal(t, wantCode, bizCode)
}

func validGeneralPayload() *settingsv1.GeneralSettingDoc {
	return &settingsv1.GeneralSettingDoc{
		SiteName:      "Acme Cloud",
		LoginHeadline: "欢迎登录 Acme",
		LoginSubtitle: "企业级统一管理控制台",
		LogoUrl:       "https://cdn.example.com/logo.png",
		SupportEmail:  "support@example.com",
		Copyright:     "© 2026 Acme Inc.",
		IcpNumber:     "京ICP备20260001号",
		IcpUrl:        "https://beian.miit.gov.cn",
		Appearance: &settingsv1.AppearanceDefaults{
			Theme:        "dark",
			ColorPrimary: "#4F46E5",
			SidebarTheme: "dark",
			Layout:       "side",
			ContentWidth: "fluid",
			Tag:          true,
			Collapse:     false,
			Search:       true,
		},
	}
}

func validLegalPayload() *settingsv1.LegalSettingDoc {
	return &settingsv1.LegalSettingDoc{
		ShowLinks:                 true,
		RequireCheckboxOnRegister: true,
		ShowLoginImplicitNotice:   true,
		Terms: &settingsv1.LegalDocumentItem{
			Mode:    "markdown",
			Title:   "用户服务协议",
			Version: "v2.0",
			Content: "# 服务协议\n\n请仔细阅读并遵守本协议。",
		},
		Privacy: &settingsv1.LegalDocumentItem{
			Mode:    "url",
			Title:   "隐私保护政策",
			Version: "v2.0",
			Url:     "https://example.com/privacy",
		},
	}
}

func TestSettingDoc_DefaultsLifecycleAuditAndConflict(t *testing.T) {
	fx := setupSettingDocFixture(t)
	ctx := docActorCtx("100001", 1100, "doc_admin")

	// 1. 未落库默认返回 version=0, source=default
	genDef, err := fx.server.GetSettingDoc(ctx, &settingsv1.GetSettingDocRequest{Group: SettingDocGroupGeneral})
	require.NoError(t, err)
	require.Equal(t, SettingDocGroupGeneral, genDef.GetGroup())
	require.Equal(t, settingDocSourceDefault, genDef.GetSource())
	require.Equal(t, int64(0), genDef.GetVersion())
	require.Equal(t, int32(30), genDef.GetCacheMaxAgeSeconds())
	require.Equal(t, "staratlas", genDef.GetGeneral().GetSiteName())
	require.Equal(t, "#2563eb", genDef.GetGeneral().GetAppearance().GetColorPrimary())

	// 2. 首次保存若传 expectedVersion != 0 返回 48309 冲突
	_, err = fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 1,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: validGeneralPayload()},
	})
	assertBizCode(t, err, xerr.SettingDocConflict, codes.Aborted)

	// 3. 首次显式保存（expectedVersion=0）写入 lock_version=1 与同事务审计
	saved1, err := fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: validGeneralPayload()},
	})
	require.NoError(t, err)
	require.Equal(t, settingDocSourceTenant, saved1.GetSource())
	require.Equal(t, int64(1), saved1.GetVersion())
	require.Equal(t, int64(1100), saved1.GetUpdatedBy())
	require.NotEmpty(t, saved1.GetUpdatedAt())
	// 颜色规范化为小写
	require.Equal(t, "#4f46e5", saved1.GetGeneral().GetAppearance().GetColorPrimary())

	t1DBCtx := tenant.WithTenant(t.Context(), "100001")
	var audits []model.SettingAudit
	require.NoError(t, fx.db.WithContext(t1DBCtx).Where("tenant_id = ? AND setting_key = ?", "100001", "doc.general").Order("after_version asc").Find(&audits).Error)
	require.Len(t, audits, 1)
	require.Equal(t, "doc.general", audits[0].StorageKey)
	require.Equal(t, "default", audits[0].BeforeSource)
	require.Equal(t, "explicit", audits[0].AfterSource)
	require.Equal(t, int64(0), audits[0].BeforeVersion)
	require.Equal(t, int64(1), audits[0].AfterVersion)
	require.Equal(t, int64(1100), audits[0].OperatorUserID.Int64())

	// 4. 幂等无变更保存不递增版本、不新增审计
	same, err := fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 1,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: validGeneralPayload()},
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), same.GetVersion())
	require.NoError(t, fx.db.WithContext(t1DBCtx).Where("tenant_id = ? AND setting_key = ?", "100001", "doc.general").Find(&audits).Error)
	require.Len(t, audits, 1)

	// 5. 过期版本更新返回 48309
	updatedPayload := validGeneralPayload()
	updatedPayload.SiteName = "Acme Cloud V2"
	_, err = fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: updatedPayload},
	})
	assertBizCode(t, err, xerr.SettingDocConflict, codes.Aborted)

	// 6. 正确版本更新递增至 version=2 并记录审计
	saved2, err := fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 1,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: updatedPayload},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), saved2.GetVersion())
	require.Equal(t, "Acme Cloud V2", saved2.GetGeneral().GetSiteName())

	require.NoError(t, fx.db.WithContext(t1DBCtx).Where("tenant_id = ? AND setting_key = ?", "100001", "doc.general").Order("after_version asc").Find(&audits).Error)
	require.Len(t, audits, 2)
	require.Equal(t, int64(1), audits[1].BeforeVersion)
	require.Equal(t, int64(2), audits[1].AfterVersion)
	require.Equal(t, "explicit", audits[1].BeforeSource)

	// 7. 审计写入失败时同事务回滚，文档表版本号保持不变
	fx.store.inner.beforeAuditHook = func(*gorm.DB) error {
		return errors.New("simulated audit write failure")
	}
	rollbackPayload := validGeneralPayload()
	rollbackPayload.SiteName = "Should Rollback"
	_, err = fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 2,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: rollbackPayload},
	})
	require.Error(t, err)
	fx.store.inner.beforeAuditHook = nil

	afterRollback, err := fx.server.GetSettingDoc(ctx, &settingsv1.GetSettingDocRequest{
		Group: SettingDocGroupGeneral,
		Mode:  "authoritative",
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), afterRollback.GetVersion())
	require.Equal(t, "Acme Cloud V2", afterRollback.GetGeneral().GetSiteName())
}

func TestSettingDoc_ValidationBoundariesXSSAndProtocols(t *testing.T) {
	fx := setupSettingDocFixture(t, WithSettingDocAllowDevHTTP(false))
	ctx := docActorCtx("100001", 1100, "doc_admin")

	// 未知文档组返回 48307
	_, err := fx.server.GetSettingDoc(ctx, &settingsv1.GetSettingDocRequest{Group: "unknown"})
	assertBizCode(t, err, xerr.SettingDocNotFound, codes.NotFound)
	_, err = fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{Group: "unknown", ExpectedVersion: 0})
	assertBizCode(t, err, xerr.SettingDocNotFound, codes.NotFound)

	// oneof 载荷与 group 不匹配返回 48308
	_, err = fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_Legal{Legal: validLegalPayload()},
	})
	assertBizCode(t, err, xerr.SettingDocInvalid, codes.InvalidArgument)

	// General 非法用例
	generalCases := []struct {
		name   string
		mutate func(*settingsv1.GeneralSettingDoc)
	}{
		{"空站点名", func(g *settingsv1.GeneralSettingDoc) { g.SiteName = "   " }},
		{"超长站点名", func(g *settingsv1.GeneralSettingDoc) { g.SiteName = strings.Repeat("站", 41) }},
		{"非法邮箱", func(g *settingsv1.GeneralSettingDoc) { g.SupportEmail = "not-an-email" }},
		{"javascript Logo", func(g *settingsv1.GeneralSettingDoc) { g.LogoUrl = "javascript:alert(1)" }},
		{"data Logo", func(g *settingsv1.GeneralSettingDoc) { g.LogoUrl = "data:image/svg+xml,<svg/>" }},
		{"javascript ICP URL", func(g *settingsv1.GeneralSettingDoc) { g.IcpUrl = "javascript:void(0)" }},
		{"内嵌凭据 Logo", func(g *settingsv1.GeneralSettingDoc) { g.LogoUrl = "https://user:pass@cdn.example.com/a.png" }},
		{"非法主题", func(g *settingsv1.GeneralSettingDoc) { g.Appearance.Theme = "neon" }},
		{"非预设色板主色", func(g *settingsv1.GeneralSettingDoc) { g.Appearance.ColorPrimary = "#123456" }},
		{"非法侧边栏色调", func(g *settingsv1.GeneralSettingDoc) { g.Appearance.SidebarTheme = "light" }},
		{"非法布局", func(g *settingsv1.GeneralSettingDoc) { g.Appearance.Layout = "grid" }},
		{"非法内容宽度", func(g *settingsv1.GeneralSettingDoc) { g.Appearance.ContentWidth = "wide" }},
		{"缺少外观结构", func(g *settingsv1.GeneralSettingDoc) { g.Appearance = nil }},
	}
	for _, tc := range generalCases {
		t.Run("general_"+tc.name, func(t *testing.T) {
			p := validGeneralPayload()
			tc.mutate(p)
			_, callErr := fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
				Group:           SettingDocGroupGeneral,
				ExpectedVersion: 0,
				Payload:         &settingsv1.UpdateSettingDocRequest_General{General: p},
			})
			assertBizCode(t, callErr, xerr.SettingDocInvalid, codes.InvalidArgument)
		})
	}

	// Legal 非法用例（非 dev 环境严格拦截 http://localhost 与 XSS）
	legalCases := []struct {
		name   string
		mutate func(*settingsv1.LegalSettingDoc)
	}{
		{"非法模式", func(l *settingsv1.LegalSettingDoc) { l.Terms.Mode = "html" }},
		{"非dev拒绝localhost http", func(l *settingsv1.LegalSettingDoc) { l.Privacy.Url = "http://localhost:3000/privacy" }},
		{"拒绝外网http", func(l *settingsv1.LegalSettingDoc) { l.Privacy.Url = "http://example.com/privacy" }},
		{"拒绝javascript外链", func(l *settingsv1.LegalSettingDoc) { l.Privacy.Url = "javascript:alert(1)" }},
		{"url模式空链接", func(l *settingsv1.LegalSettingDoc) { l.Privacy.Url = "" }},
		{"正文含script标签", func(l *settingsv1.LegalSettingDoc) { l.Terms.Content = "条款<script>alert(1)</script>" }},
		{"正文含onerror事件", func(l *settingsv1.LegalSettingDoc) { l.Terms.Content = `<img src=x onerror=alert(1)>` }},
		{"正文含javascript协议", func(l *settingsv1.LegalSettingDoc) { l.Terms.Content = `[点我](javascript:alert(1))` }},
		{"正文超长20001", func(l *settingsv1.LegalSettingDoc) { l.Terms.Content = strings.Repeat("条", 20001) }},
	}
	for _, tc := range legalCases {
		t.Run("legal_"+tc.name, func(t *testing.T) {
			p := validLegalPayload()
			tc.mutate(p)
			_, callErr := fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
				Group:           SettingDocGroupLegal,
				ExpectedVersion: 0,
				Payload:         &settingsv1.UpdateSettingDocRequest_Legal{Legal: p},
			})
			assertBizCode(t, callErr, xerr.SettingDocInvalid, codes.InvalidArgument)
		})
	}

	// dev 环境允许 http://localhost，但仍拒绝外网 http://
	devFx := setupSettingDocFixture(t, WithSettingDocAllowDevHTTP(true))
	devLegal := validLegalPayload()
	devLegal.Privacy.Url = "http://localhost:5173/privacy"
	savedDevLegal, err := devFx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupLegal,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_Legal{Legal: devLegal},
	})
	require.NoError(t, err)
	require.Equal(t, "http://localhost:5173/privacy", savedDevLegal.GetLegal().GetPrivacy().GetUrl())

	devBadExternal := validLegalPayload()
	devBadExternal.Privacy.Url = "http://example.com/privacy"
	_, err = devFx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupLegal,
		ExpectedVersion: 1,
		Payload:         &settingsv1.UpdateSettingDocRequest_Legal{Legal: devBadExternal},
	})
	assertBizCode(t, err, xerr.SettingDocInvalid, codes.InvalidArgument)

	// 超长合法条款正文（5000 字符）保存成功，且审计摘要控制在 480 rune 以内且不含原文片段
	longLegal := validLegalPayload()
	longLegal.Terms.Content = "SUPER_LONG_TERMS_BODY_" + strings.Repeat("合规正文内容。", 700)
	_, err = fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupLegal,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_Legal{Legal: longLegal},
	})
	require.NoError(t, err)
	var legalAudit model.SettingAudit
	require.NoError(t, fx.db.WithContext(tenant.WithTenant(t.Context(), "100001")).Where("tenant_id = ? AND setting_key = ?", "100001", "doc.legal").Take(&legalAudit).Error)
	require.LessOrEqual(t, utf8.RuneCountInString(legalAudit.AfterValue), maxSettingDocAuditValueRunes)
	require.NotContains(t, legalAudit.AfterValue, "SUPER_LONG_TERMS_BODY_")

	// auth_security 硬边界校验
	badSecCases := []struct {
		attempts int32
		lockMin  int32
		minLen   int32
	}{
		{0, 15, 8},
		{2, 15, 8},
		{21, 15, 8},
		{5, 0, 8},
		{5, 4, 8},
		{5, 121, 8},
		{5, 15, 0},
		{5, 15, 7},
		{5, 15, 33},
	}
	for _, tc := range badSecCases {
		_, callErr := fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
			Group:           SettingDocGroupAuthSecurity,
			ExpectedVersion: 0,
			Payload: &settingsv1.UpdateSettingDocRequest_AuthSecurity{
				AuthSecurity: &settingsv1.AuthSecuritySettingDoc{
					MaxLoginAttempts:    tc.attempts,
					LockDurationMinutes: tc.lockMin,
					PasswordMinLength:   tc.minLen,
				},
			},
		})
		assertBizCode(t, callErr, xerr.SettingDocInvalid, codes.InvalidArgument)
	}

	// 边界极值合法通过
	secSaved, err := fx.server.UpdateSettingDoc(ctx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupAuthSecurity,
		ExpectedVersion: 0,
		Payload: &settingsv1.UpdateSettingDocRequest_AuthSecurity{
			AuthSecurity: &settingsv1.AuthSecuritySettingDoc{
				MaxLoginAttempts:    3,
				LockDurationMinutes: 120,
				PasswordMinLength:   32,
			},
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), secSaved.GetVersion())
	require.Equal(t, int32(3), secSaved.GetAuthSecurity().GetMaxLoginAttempts())
	require.Equal(t, int32(120), secSaved.GetAuthSecurity().GetLockDurationMinutes())
	require.Equal(t, int32(32), secSaved.GetAuthSecurity().GetPasswordMinLength())
}

func TestSettingDoc_PermissionAndTenantIsolation(t *testing.T) {
	fx := setupSettingDocFixture(t)
	roCtx := docActorCtx("100001", 1101, "doc_ro")
	wildCtx := docActorCtx("100001", 1102, "doc_wild")
	t1Admin := docActorCtx("100001", 1100, "doc_admin")
	t2Admin := docActorCtx("100002", 1200, "t2_doc_admin")

	// 只读用户仅能查看 general，无权编辑 general 或查看 legal / auth_security
	_, err := fx.server.GetSettingDoc(roCtx, &settingsv1.GetSettingDocRequest{Group: SettingDocGroupGeneral})
	require.NoError(t, err)

	_, err = fx.server.GetSettingDoc(roCtx, &settingsv1.GetSettingDocRequest{Group: SettingDocGroupLegal})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = fx.server.GetSettingDoc(roCtx, &settingsv1.GetSettingDocRequest{Group: SettingDocGroupAuthSecurity})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = fx.server.UpdateSettingDoc(roCtx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: validGeneralPayload()},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 仅持通配符 * 的角色无法绕过精确权限校验
	_, err = fx.server.GetSettingDoc(wildCtx, &settingsv1.GetSettingDocRequest{Group: SettingDocGroupGeneral})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 多租户完全隔离
	p1 := validGeneralPayload()
	p1.SiteName = "Tenant One Portal"
	_, err = fx.server.UpdateSettingDoc(t1Admin, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: p1},
	})
	require.NoError(t, err)

	t2Rec, err := fx.server.GetSettingDoc(t2Admin, &settingsv1.GetSettingDocRequest{Group: SettingDocGroupGeneral})
	require.NoError(t, err)
	require.Equal(t, int64(0), t2Rec.GetVersion())
	require.Equal(t, "staratlas", t2Rec.GetGeneral().GetSiteName())
}

func incomingDocMachineCtx(t *testing.T, issuer *rpctest.TestMachineIssuer, callerService, tid string) context.Context {
	t.Helper()
	rules := []rpctest.TestMachineRule{
		{
			Target:   "system",
			Methods:  []string{settingsv1.SettingsService_GetRuntimeAuthSecurityPolicy_FullMethodName},
			Scope:    "blade.rpc.system.runtime-settings",
			Callers:  []string{"auth", "vpn"},
			Identity: "either",
		},
	}
	srvInt := issuer.ServerInterceptor(t, "system", rules)
	tok := issuer.SignToken(t, callerService, "service-system", jwt.RPCMachineScope, "blade.rpc.system.runtime-settings", jwt.RPCTenantScope(tid))
	md := metadata.Pairs("authorization", "Bearer "+tok, rpc.MetadataTenantID, tid)
	inCtx := tenant.WithTenant(metadata.NewIncomingContext(t.Context(), md), tid)
	var authed context.Context
	_, err := srvInt(inCtx, nil, &grpc.UnaryServerInfo{FullMethod: settingsv1.SettingsService_GetRuntimeAuthSecurityPolicy_FullMethodName}, func(c context.Context, _ any) (any, error) {
		authed = c
		return nil, nil
	})
	require.NoError(t, err)
	return authed
}

func TestSettingDoc_RuntimeAuthSecurityPolicyAuthorization(t *testing.T) {
	fx := setupSettingDocFixture(t)
	issuer := rpctest.NewTestMachineIssuer(t, "auth", "vpn", "system")
	adminCtx := docActorCtx("100001", 1100, "doc_admin")

	// 未携带机器身份返回 Unauthenticated
	_, err := fx.server.GetRuntimeAuthSecurityPolicy(tenant.WithTenant(context.Background(), "100001"), &settingsv1.GetRuntimeAuthSecurityPolicyRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// service-vpn 无权访问 auth 命名空间安全策略
	vpnCtx := incomingDocMachineCtx(t, issuer, "vpn", "100001")
	_, err = fx.server.GetRuntimeAuthSecurityPolicy(vpnCtx, &settingsv1.GetRuntimeAuthSecurityPolicyRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 机器主体混入伪造用户 metadata 拒绝
	authCtx := incomingDocMachineCtx(t, issuer, "auth", "100001")
	spoofAuthCtx := metadata.NewIncomingContext(
		authCtx,
		metadata.Pairs(rpc.MetadataTenantID, "100001", rpc.MetadataUserID, "1100"),
	)
	_, err = fx.server.GetRuntimeAuthSecurityPolicy(spoofAuthCtx, &settingsv1.GetRuntimeAuthSecurityPolicyRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// service-auth 读取默认值 (5, 15, 8, 0)
	pol0, err := fx.server.GetRuntimeAuthSecurityPolicy(authCtx, &settingsv1.GetRuntimeAuthSecurityPolicyRequest{
		ReadMode: settings.ReadCached,
	})
	require.NoError(t, err)
	require.Equal(t, int32(5), pol0.GetMaxLoginAttempts())
	require.Equal(t, int32(15), pol0.GetLockDurationMinutes())
	require.Equal(t, int32(8), pol0.GetPasswordMinLength())
	require.Equal(t, int64(0), pol0.GetVersion())

	// 管理员更新后，缓存立即失效，service-auth 可读到最新值
	_, err = fx.server.UpdateSettingDoc(adminCtx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupAuthSecurity,
		ExpectedVersion: 0,
		Payload: &settingsv1.UpdateSettingDocRequest_AuthSecurity{
			AuthSecurity: &settingsv1.AuthSecuritySettingDoc{
				MaxLoginAttempts:    8,
				LockDurationMinutes: 30,
				PasswordMinLength:   12,
			},
		},
	})
	require.NoError(t, err)

	pol1, err := fx.server.GetRuntimeAuthSecurityPolicy(authCtx, &settingsv1.GetRuntimeAuthSecurityPolicyRequest{
		ReadMode: settings.ReadCached,
	})
	require.NoError(t, err)
	require.Equal(t, int32(8), pol1.GetMaxLoginAttempts())
	require.Equal(t, int32(30), pol1.GetLockDurationMinutes())
	require.Equal(t, int32(12), pol1.GetPasswordMinLength())
	require.Equal(t, int64(1), pol1.GetVersion())
}

func TestSettingDoc_CacheTTLInvalidationAndPublicSiteRedaction(t *testing.T) {
	fx := setupSettingDocFixture(t)
	adminCtx := docActorCtx("100001", 1100, "doc_admin")

	// 1. 首次匿名读取公开站点配置回源 DB 并缓存到 Redis（TTL <= 30s）
	pub1, err := fx.server.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.Equal(t, "100001", pub1.GetTenantId())
	require.Equal(t, "staratlas", pub1.GetSiteName())
	require.Equal(t, int64(0), pub1.GetDocVersions().GetGeneral())
	require.Equal(t, int64(0), pub1.GetDocVersions().GetLegal())
	readsAfterFirst := fx.store.reads.Load()
	require.Equal(t, int32(2), readsAfterFirst) // general + legal

	pubKey, _ := publicSiteCacheKeys("100001")
	require.True(t, fx.mini.Exists(pubKey))
	ttl := fx.mini.TTL(pubKey)
	require.Greater(t, ttl, time.Duration(0))
	require.LessOrEqual(t, ttl, config.MaxRuntimeSettingCacheTTL)

	// 二次读取命中 Redis，不增加 DB 读次数
	pub2, err := fx.server.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.Equal(t, "staratlas", pub2.GetSiteName())
	require.Equal(t, readsAfterFirst, fx.store.reads.Load())

	// 2. 更新 auth_security 不影响公开站点配置缓存，且公开配置绝不包含安全策略字段
	_, err = fx.server.UpdateSettingDoc(adminCtx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupAuthSecurity,
		ExpectedVersion: 0,
		Payload: &settingsv1.UpdateSettingDocRequest_AuthSecurity{
			AuthSecurity: &settingsv1.AuthSecuritySettingDoc{
				MaxLoginAttempts:    10,
				LockDurationMinutes: 45,
				PasswordMinLength:   14,
			},
		},
	})
	require.NoError(t, err)
	require.True(t, fx.mini.Exists(pubKey), "更新 auth_security 不应误删公开站点缓存")

	// 3. 更新 general 立即失效 general 与 publicsite 缓存（含瞬态 Redis 失效重试恢复）
	fx.redis.failEvalCount.Store(1)
	genPayload := validGeneralPayload()
	genPayload.SiteName = "Brand Live"
	_, err = fx.server.UpdateSettingDoc(adminCtx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupGeneral,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_General{General: genPayload},
	})
	require.NoError(t, err)
	require.False(t, fx.mini.Exists(pubKey), "更新 general 后应立即失效公开站点缓存")

	pub3, err := fx.server.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.Equal(t, "Brand Live", pub3.GetSiteName())
	require.Equal(t, int64(1), pub3.GetDocVersions().GetGeneral())
	require.Equal(t, int64(0), pub3.GetDocVersions().GetLegal())
	require.Equal(t, "#4f46e5", pub3.GetAppearance().GetColorPrimary())

	// 4. 更新 legal 同步失效公开站点缓存并体现在公开输出
	_, err = fx.server.UpdateSettingDoc(adminCtx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupLegal,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_Legal{Legal: validLegalPayload()},
	})
	require.NoError(t, err)
	require.False(t, fx.mini.Exists(pubKey), "更新 legal 后应立即失效公开站点缓存")

	pub4, err := fx.server.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.True(t, pub4.GetLegal().GetShowLinks())
	require.True(t, pub4.GetLegal().GetRequireCheckboxOnRegister())
	require.Equal(t, int64(1), pub4.GetDocVersions().GetGeneral())
	require.Equal(t, int64(1), pub4.GetDocVersions().GetLegal())

	// 5. 缓存条目损坏时自动清理并安全回源数据库
	require.NoError(t, fx.mini.Set(pubKey, "{corrupt-json"))
	pub5, err := fx.server.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.Equal(t, "Brand Live", pub5.GetSiteName())

	// 6. 冻结或不存在的租户返回安全默认值且不写入 Redis 缓存（防枚举与防缓存刷爆）
	frozenPub, err := fx.server.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "100003"})
	require.NoError(t, err)
	require.Equal(t, "staratlas", frozenPub.GetSiteName())
	require.Equal(t, int64(0), frozenPub.GetDocVersions().GetGeneral())
	frozenKey, _ := publicSiteCacheKeys("100003")
	require.False(t, fx.mini.Exists(frozenKey))

	// 非法租户标识返回 InvalidArgument
	_, err = fx.server.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "bad tenant!"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
