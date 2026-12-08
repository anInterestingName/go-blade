// Package test 验证 Auth 浏览器会话与 System 真实安全写入的跨服务边界。
package test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	authtestkit "github.com/go-blade/services/auth/testkit"
	systemtestkit "github.com/go-blade/services/system/testkit"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TestBrowserSessionsSecurityThroughSystem 验证真实安全 RPC 写入后旧会话不能刷新或复活。
func TestBrowserSessionsSecurityThroughSystem(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "browser.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	runBrowserSessionServices(t, db, nil)
}

// TestBrowserSessionsPostgreSQLAndRedis 只接受专用验收数据库，验证真实 PostgreSQL 行锁与共享 Redis。
func TestBrowserSessionsPostgreSQLAndRedis(t *testing.T) {
	dsn := os.Getenv("BLADE_SESSION_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("未提供专用 PostgreSQL 验收数据库")
	}
	cfg, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	require.Equal(t, "blade_session_acceptance", cfg.Database, "只允许专用验收库，禁止使用业务库")
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	address := os.Getenv("BLADE_SESSION_REDIS_ADDRESS")
	require.NotEmpty(t, address)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: address, Type: zeroredis.NodeType})
	pkgredis.SetRedis(rds)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	runBrowserSessionServices(t, db, rds)
}

func runBrowserSessionServices(t *testing.T, db *gorm.DB, rds *zeroredis.Redis) {
	t.Helper()
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	first, err := authtestkit.NewEmbeddedAuthServer(db, rds, strings.Repeat("s", 32), true)
	require.NoError(t, err)
	second, err := authtestkit.NewEmbeddedAuthServer(db, rds, strings.Repeat("s", 32), true)
	require.NoError(t, err)
	system, err := systemtestkit.NewEmbeddedSystemServer(db, nil)
	require.NoError(t, err)
	require.NoError(t, db.Exec("INSERT INTO blade_tenant (id,tenant_id,tenant_name,status,is_deleted,security_revision) VALUES (1,'100001','验收租户',1,0,0)").Error)
	require.NoError(t, db.Exec("INSERT INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,is_deleted) VALUES (8,'000000','平台管理员','administrator',1,0)").Error)
	require.NoError(t, db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,role_id,status,is_deleted) VALUES (800,'000000','platform_admin','fixture','平台管理员','8',1,0)").Error)
	require.NoError(t, db.Exec("INSERT INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,is_deleted) VALUES (9,'100001','管理员','administrator',1,0)").Error)
	require.NoError(t, db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,role_id,status,is_deleted) VALUES (900,'100001','session_admin','fixture','管理员','9',1,0)").Error)
	platformCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), tenant.DefaultTenantID), &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 800, RoleID: "8", RoleName: "administrator"})
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 900, RoleID: "9", RoleName: "administrator"})
	login := func(t *testing.T, account string) *authv1.BrowserSessionResponse {
		t.Helper()
		cap, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, err)
		out, err := first.LoginBrowserSession(ctx, &authv1.BrowserSessionLoginRequest{RememberLogin: true, Login: &authv1.LoginRequest{TenantId: "100001", Account: account, Password: "Synthetic#123", CaptchaKey: cap.Key, CaptchaCode: cap.Code}})
		require.NoError(t, err)
		return out
	}
	var userID int64 = 1000
	for _, scenario := range []string{"password", "reset", "admin-password", "freeze-unfreeze", "delete", "tenant-disable-enable", "email"} {
		t.Run(scenario, func(t *testing.T) {
			userID++
			account := "session_" + scenario
			hash, err := bcrypt.GenerateFromPassword([]byte("Synthetic#123"), bcrypt.DefaultCost)
			require.NoError(t, err)
			require.NoError(t, db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,role_id,email,status,is_deleted) VALUES (?,'100001',?,?,'验收用户','','',1,0)", userID, account, string(hash)).Error)
			old := login(t, account)
			switch scenario {
			case "password":
				_, err = system.UpdatePassword(jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: userID}), &systemv1.UpdatePasswordRequest{OldPassword: "Synthetic#123", NewPassword: "Changed#456"})
			case "reset":
				_, err = system.ResetPassword(ctx, &systemv1.ResetPasswordRequest{UserIds: []int64{userID}})
			case "admin-password":
				_, err = system.SaveUser(ctx, &systemv1.SaveUserRequest{Id: userID, Account: account, Name: "验收用户", Password: "Changed#456", Status: 1})
			case "freeze-unfreeze":
				_, err = system.SaveUser(ctx, &systemv1.SaveUserRequest{Id: userID, Account: account, Name: "验收用户", Status: 2})
				require.NoError(t, err)
				_, err = system.SaveUser(ctx, &systemv1.SaveUserRequest{Id: userID, Account: account, Name: "验收用户", Status: 1})
			case "delete":
				_, err = system.DeleteUsers(ctx, &systemv1.DeleteUsersRequest{Ids: []int64{userID}})
			case "tenant-disable-enable":
				_, denyErr := system.SaveTenant(ctx, &systemv1.SaveTenantRequest{Id: 1, TenantId: "100001", TenantName: "验收租户", Status: 2})
				require.Equal(t, codes.PermissionDenied, status.Code(denyErr))
				_, err = system.SaveTenant(platformCtx, &systemv1.SaveTenantRequest{Id: 1, TenantId: "100001", TenantName: "验收租户", Status: 2})
				require.NoError(t, err)
				_, err = system.SaveTenant(platformCtx, &systemv1.SaveTenantRequest{Id: 1, TenantId: "100001", TenantName: "验收租户", Status: 1})
			case "email":
				_, err = system.SaveUser(ctx, &systemv1.SaveUserRequest{Id: userID, Account: account, Name: "验收用户", Email: "changed@example.test", Status: 1})
			}
			require.NoError(t, err)
			out, err := second.RefreshBrowserSession(context.Background(), &authv1.BrowserSessionCredentialRequest{Credential: old.Credential})
			require.Nil(t, out)
			require.Equal(t, codes.Unauthenticated, status.Code(err))
		})
	}
	// 新服务实例读取共享数据库：默认 30 秒单次宽限允许首轮并发重传完成一次恢复轮换（V1->V2、V1->V3），
	// 第 3 次重放 V1 或后续使用被覆盖的 V2 将立即撤销整个后继会话族。
	old := login(t, "session_email")
	var wg sync.WaitGroup
	success := make(chan *authv1.BrowserSessionResponse, 2)
	failed := make(chan error, 2)
	for _, instance := range []authv1.AuthServiceServer{first, second} {
		wg.Go(func() {
			out, err := instance.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: old.Credential})
			if err != nil {
				failed <- err
			} else {
				success <- out
			}
		})
	}
	wg.Wait()
	require.Empty(t, failed)
	require.Len(t, success, 2)
	r1 := <-success
	r2 := <-success
	if r1.SessionVersion > r2.SessionVersion {
		r1, r2 = r2, r1
	}
	require.EqualValues(t, 2, r1.SessionVersion)
	require.EqualValues(t, 3, r2.SessionVersion)
	require.NotEqual(t, r1.Credential, r2.Credential)
	// 第三次使用旧凭据 V1 触发重放撤销，后继 V3（以及已失效的 V2）均不能再刷新。
	_, err = second.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: old.Credential})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = second.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: r2.Credential})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	// 安全写入与刷新竞争：不论先后次序，事件提交后所有旧授权及其后继均不能继续刷新。
	raceSession := login(t, "session_email")
	var raceOutput *authv1.BrowserSessionResponse
	var refreshErr, mutationErr error
	wg.Go(func() {
		raceOutput, refreshErr = first.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: raceSession.Credential})
	})
	wg.Go(func() {
		_, mutationErr = system.ResetPassword(ctx, &systemv1.ResetPasswordRequest{UserIds: []int64{userID}})
	})
	wg.Wait()
	require.NoError(t, mutationErr)
	credential := raceSession.Credential
	if refreshErr == nil {
		require.NotNil(t, raceOutput)
		credential = raceOutput.Credential
	} else {
		require.Equal(t, codes.Unauthenticated, status.Code(refreshErr))
	}
	_, err = second.RefreshBrowserSession(ctx, &authv1.BrowserSessionCredentialRequest{Credential: credential})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}
