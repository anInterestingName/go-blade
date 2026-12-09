//go:build integration

package server

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// TestIntegration_SystemPostgreSQL 校验版本化结构下的行级权限、报表和受管配置。
func TestIntegration_SystemPostgreSQL(t *testing.T) {
	fixture := func(t *testing.T) *gorm.DB {
		t.Helper()
		return testkit.PostgreSQLDatabase(t, filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations"))
	}
	t.Run("角色与部门范围", func(t *testing.T) {
		s, db, ctx := securityServerForDB(t, fixture(t))
		verifyAuthorizationDataScope(t, s, db, ctx)
	})
	t.Run("写入数据权限", func(t *testing.T) {
		s, db, ctx := securityServerForDB(t, fixture(t))
		verifyAuthorizationScopedWrites(t, s, db, ctx)
	})
	t.Run("用户关联名称", func(t *testing.T) {
		s, db, ctx := securityServerForDB(t, fixture(t))
		verifyManagedUserTranslations(t, s, db, ctx)
	})
	t.Run("本人改密与安全修订", func(t *testing.T) {
		s, db, ctx := securityServerForDB(t, fixture(t))
		previous, err := bcrypt.GenerateFromPassword([]byte("OldExample123"), bcrypt.MinCost)
		require.NoError(t, err)
		require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id=2").UpdateColumns(map[string]any{"password": string(previous), "security_revision": 4}).Error)
		_, err = s.UpdatePassword(ctx, &systemv1.UpdatePasswordRequest{OldPassword: "OldExample123", NewPassword: "NewExample123"})
		require.NoError(t, err)
		var updated model.User
		require.NoError(t, db.WithContext(ctx).First(&updated, 2).Error)
		require.EqualValues(t, 5, updated.SecurityRevision)
		require.NoError(t, bcrypt.CompareHashAndPassword([]byte(updated.Password), []byte("NewExample123")))
		require.Error(t, bcrypt.CompareHashAndPassword([]byte(updated.Password), []byte("OldExample123")))
	})
	t.Run("报表租户和撤权", func(t *testing.T) {
		s, db, ctx := securityServerForDB(t, fixture(t))
		verifyMonthlyReportDataScope(t, s, db, ctx)
	})
	t.Run("跨租户邮箱冲突和平台租户目录", func(t *testing.T) {
		s, db, _ := securityServerForDB(t, fixture(t))
		ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 1})
		foreign := tenant.WithTenant(t.Context(), "100002")
		const email = "other-owner@example.test"
		require.NoError(t, db.WithContext(foreign).Create(&model.User{ID: 5, Account: email, Email: email, Name: "另一个租户", Status: 1}).Error)
		_, err := s.SaveUser(ctx, &systemv1.SaveUserRequest{Email: " OTHER-OWNER@example.test ", Name: "冲突用户", Password: "OnlyForTests123"})
		require.ErrorContains(t, err, "邮箱已被使用")
		code, _, parsed := xerr.ParseGrpcBizError(status.Convert(err).Message())
		require.True(t, parsed)
		require.EqualValues(t, xerr.DataAlreadyExist, code)
		require.NoError(t, db.WithContext(foreign).Create(&model.Tenant{ID: 15, TenantID: "100002", TenantName: "跨租户目录验证", Status: 1}).Error)
		platformBase := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
		require.NoError(t, db.WithContext(platformBase).Create(&model.Role{ID: 110, RoleName: "平台超管", RoleAlias: "administrator", DataScopeType: 1}).Error)
		require.NoError(t, db.WithContext(platformBase).Create(&model.User{ID: 111, Account: "platform_admin", RoleID: "110", Status: 1}).Error)
		platform := jwt.WithClaims(platformBase, &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 111, RoleID: "110", RoleName: "administrator"})
		out, err := s.ListTenants(platform, &systemv1.ListTenantsRequest{TenantName: "目录验证"})
		require.NoError(t, err)
		require.Len(t, out.Records, 1)
		require.Equal(t, "100002", out.Records[0].TenantId)
	})
	t.Run("受管键隔离与并发版本", func(t *testing.T) {
		verifyPostgreSQLManagedSettings(t, fixture(t))
	})
	t.Run("系统设置文档并发锁与认证开关", func(t *testing.T) {
		verifyPostgreSQLSystemSettingDocsAndAuthSwitches(t, fixture(t))
	})
	t.Run("双副本缓存", func(t *testing.T) {
		address := os.Getenv("BLADE_TEST_REDIS_ADDR")
		if address == "" {
			t.Skip("需要隔离 Redis 的 BLADE_TEST_REDIS_ADDR")
		}
		runSettingsRedisAndTwoSystemReplicas(t, fixture(t), address)
	})
}

func verifyPostgreSQLManagedSettings(t *testing.T, db *gorm.DB) {
	t.Helper()
	const tenantID = "CaseTenant"
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), tenantID), &jwt.BladeClaims{TenantID: tenantID, UserID: 7, DeptID: 9})
	def := vpnv1.OperatorGrantEnabled
	store := newGormManagedSettingStore(db)
	server := NewSystemServer(&svc.ServiceContext{DB: db})
	require.NoError(t, db.WithContext(ctx).Create(&model.Param{ID: 81, TenantID: tenantID, ParamName: "公开参数", ParamKey: "public.key", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Param{ID: 82, TenantID: tenantID, ParamName: "旧配置", ParamKey: "\t SETtingS.vpn.subscription.operator_grant_enabled \n", Status: 1}).Error)
	list, err := server.ListParams(ctx, &systemv1.ListParamsRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 1, list.Total)
	_, err = server.DeleteParams(ctx, &systemv1.DeleteParamsRequest{Ids: []int64{81, 82}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = store.Read(ctx, tenantID, def)
	code, _, _ := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.EqualValues(t, xerr.SettingsInvalidData, code)
	require.NoError(t, db.WithContext(ctx).Model(&model.Param{}).Where("id=82").UpdateColumn("is_deleted", 1).Error)
	actor := settingsActor{UserID: 7, DeptID: 9, Account: "operator"}
	for _, version := range []int64{0, 1} {
		start, done := make(chan struct{}), make(chan error, 4)
		for range 4 {
			go func() {
				<-start
				_, err := store.Update(ctx, tenantID, actor, def, version == 1, version)
				done <- err
			}()
		}
		close(start)
		successes := 0
		for range 4 {
			if err := <-done; err == nil {
				successes++
			} else {
				code, _, _ := xerr.ParseGrpcBizError(status.Convert(err).Message())
				require.EqualValues(t, xerr.SettingsConflict, code, "%v", err)
			}
		}
		require.Equal(t, 1, successes)
	}
	row, err := store.Read(ctx, tenantID, def)
	require.NoError(t, err)
	require.EqualValues(t, 2, row.Version)
	require.True(t, row.Value)
	other, err := store.Read(ctx, "casetenant", def)
	require.NoError(t, err)
	require.Equal(t, settings.SourceDefault, other.Source)
	var versions []int64
	require.NoError(t, db.WithContext(ctx).Model(&model.SettingAudit{}).Where("tenant_id = ?", tenantID).Order("after_version").Pluck("after_version", &versions).Error)
	require.Equal(t, []int64{1, 2}, versions)
}

func verifyPostgreSQLSystemSettingDocsAndAuthSwitches(t *testing.T, db *gorm.DB) {
	t.Helper()
	const tid = "000000"
	baseCtx := tenant.WithTenant(t.Context(), tid)

	// 创建仅拥有通用/条款/安全编辑权限与 auth:settings:view（只读）的租户角色与管理员，验证精确权限裁剪与写锁并发
	const (
		roleID int64 = 1123598816738699010
		userID int64 = 1123598821738699010
	)
	require.NoError(t, db.WithContext(baseCtx).Create(&model.Role{
		ID:            snowflake.ID(roleID),
		TenantID:      tid,
		RoleName:      "系统设置专项管理员",
		RoleAlias:     "settings_pg_mgr",
		Sort:          50,
		DataScopeType: 1,
		Status:        1,
	}).Error)
	require.NoError(t, db.WithContext(baseCtx).Create(&model.User{
		ID:       snowflake.ID(userID),
		TenantID: tid,
		Account:  "settings_pg_mgr",
		Password: "fixture-password",
		Name:     "设置管理员",
		RoleID:   "1123598816738699010",
		Status:   1,
	}).Error)
	// 授予 000033 迁移生成的 general/security/legal 查看与修改按钮，以及 auth:settings:view（不授 auth:settings:edit / vpn / commerce）
	menuIDs := []int64{
		1123598815738681500, 1123598815738681501, 1123598815738681502, 1123598815738681503,
		1123598815738681504, 1123598815738681505, 1123598815738681506,
		1123598815738681507, 1123598815738681508, 1123598815738681509,
		1123598815738681510, 1123598815738681511,
	}
	for i, menuID := range menuIDs {
		require.NoError(t, db.Exec(`INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES (?, ?, ?)`, int64(1123598817738990001+i), roleID, menuID).Error)
	}

	callers := map[string]rpc.ServiceCallerPolicy{
		"service-auth": {
			Caller:            "service-auth",
			AllowedNamespaces: map[string]struct{}{"auth": {}},
		},
	}
	srv := NewSystemServer(&svc.ServiceContext{DB: db}, WithSettingsCallers(callers))
	actorCtx := docActorCtx(tid, userID, "settings_pg_mgr")

	// 1. 验证 000033 迁移的 settings.auth.register.enabled 对传统 ListParams 隔离，且 ListFeatureSettings 精确裁剪仅返回 auth 域（can_edit=false）
	params, err := srv.ListParams(actorCtx, &systemv1.ListParamsRequest{Current: 1, Size: 50})
	require.NoError(t, err)
	for _, rec := range params.GetRecords() {
		require.NotContains(t, rec.GetParamKey(), "settings.auth.")
		require.NotEqual(t, "account.registerUser", rec.GetParamKey())
	}

	features, err := srv.ListFeatureSettings(actorCtx, &settingsv1.ListFeatureSettingsRequest{Mode: "authoritative"})
	require.NoError(t, err)
	require.Len(t, features.GetItems(), 3, "仅持有 auth:settings:view 的角色必须只看到 3 项 auth 开关，严禁泄露 commerce/vpn")
	for _, item := range features.GetItems() {
		require.Equal(t, authv1.SettingsNamespace, item.GetDomain())
		require.False(t, item.GetCanEdit())
		if item.GetKey() == authv1.KeyRegisterEnabled {
			require.False(t, item.GetEnabled())
			require.Equal(t, "tenant", item.GetSource())
			require.EqualValues(t, 1, item.GetVersion())
		}
	}

	// 2. 验证 blade_system_setting_doc 在真实 PostgreSQL FOR UPDATE 行锁下的并发乐观锁（仅 1 成功、其余 48309）
	for _, expectedVersion := range []int64{0, 1} {
		start, done := make(chan struct{}), make(chan error, 4)
		for i := range 4 {
			idx := i
			go func() {
				<-start
				payload := validGeneralPayload()
				payload.SiteName = fmt.Sprintf("PG并发站点-v%d-%c", expectedVersion, rune('A'+idx))
				_, uErr := srv.UpdateSettingDoc(actorCtx, &settingsv1.UpdateSettingDocRequest{
					Group:           SettingDocGroupGeneral,
					ExpectedVersion: expectedVersion,
					Payload:         &settingsv1.UpdateSettingDocRequest_General{General: payload},
				})
				done <- uErr
			}()
		}
		close(start)
		successes := 0
		for range 4 {
			if uErr := <-done; uErr == nil {
				successes++
			} else {
				code, _, parsed := xerr.ParseGrpcBizError(status.Convert(uErr).Message())
				require.True(t, parsed, "unexpected error: %v", uErr)
				require.EqualValues(t, xerr.SettingDocConflict, code, "expected 48309 conflict, got %v", uErr)
			}
		}
		require.Equal(t, 1, successes, "expectedVersion=%d 并发提交只允许 1 次成功", expectedVersion)
	}

	generalDoc, err := srv.GetSettingDoc(actorCtx, &settingsv1.GetSettingDocRequest{Group: SettingDocGroupGeneral, Mode: "authoritative"})
	require.NoError(t, err)
	require.EqualValues(t, 2, generalDoc.GetVersion())
	require.Equal(t, "tenant", generalDoc.GetSource())

	// 3. 提交 legal 与 auth_security 文档，校验审计落库、公开站点脱敏与机器 RPC GetRuntimeAuthSecurityPolicy
	_, err = srv.UpdateSettingDoc(actorCtx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupLegal,
		ExpectedVersion: 0,
		Payload:         &settingsv1.UpdateSettingDocRequest_Legal{Legal: validLegalPayload()},
	})
	require.NoError(t, err)

	_, err = srv.UpdateSettingDoc(actorCtx, &settingsv1.UpdateSettingDocRequest{
		Group:           SettingDocGroupAuthSecurity,
		ExpectedVersion: 0,
		Payload: &settingsv1.UpdateSettingDocRequest_AuthSecurity{
			AuthSecurity: &settingsv1.AuthSecuritySettingDoc{
				MaxLoginAttempts:    3,
				LockDurationMinutes: 10,
				PasswordMinLength:   12,
			},
		},
	})
	require.NoError(t, err)

	var audits []model.SettingAudit
	require.NoError(t, db.WithContext(baseCtx).Where("tenant_id = ? AND setting_key IN ?", tid, []string{"doc.general", "doc.legal", "doc.auth_security"}).Order("id asc").Find(&audits).Error)
	require.Len(t, audits, 4)
	for _, a := range audits {
		require.LessOrEqual(t, len([]rune(a.AfterValue)), 500)
	}

	issuer := rpctest.NewTestMachineIssuer(t, "auth", "system")
	authMachineCtx := incomingDocMachineCtx(t, issuer, "auth", tid)
	secPolicy, err := srv.GetRuntimeAuthSecurityPolicy(authMachineCtx, &settingsv1.GetRuntimeAuthSecurityPolicyRequest{
		ReadMode: settings.ReadAuthoritative,
	})
	require.NoError(t, err)
	require.EqualValues(t, 3, secPolicy.GetMaxLoginAttempts())
	require.EqualValues(t, 10, secPolicy.GetLockDurationMinutes())
	require.EqualValues(t, 12, secPolicy.GetPasswordMinLength())
	require.EqualValues(t, 1, secPolicy.GetVersion())

	pubCfg, err := srv.GetPublicSiteConfig(t.Context(), &settingsv1.GetPublicSiteConfigRequest{TenantId: tid})
	require.NoError(t, err)
	require.Equal(t, tid, pubCfg.GetTenantId())
	require.EqualValues(t, 2, pubCfg.GetDocVersions().GetGeneral())
	require.EqualValues(t, 1, pubCfg.GetDocVersions().GetLegal())
	require.True(t, pubCfg.GetLegal().GetShowLinks())
}
