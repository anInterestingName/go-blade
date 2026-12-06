//go:build integration

package server

import (
	"os"
	"path/filepath"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/settings"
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
