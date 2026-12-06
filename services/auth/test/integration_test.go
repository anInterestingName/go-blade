package integration_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"image/png"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/health"
	pkgredis "github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/logic"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/server"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/go-blade/services/auth/internal/types"
	"github.com/zeromicro/go-zero/core/service"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func setupAuthIntegration(t *testing.T) (authv1.AuthServiceClient, *rest.Server, *svc.ServiceContext, *gorm.DB) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("failed to start miniredis: %v", err)
	}

	dsn := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("failed to open sqlite: %v", err)
	}
	if err := db.Use(tenant.NewTenantPlugin()); err != nil {
		t.Fatalf("failed to use tenant plugin: %v", err)
	}
	if err := db.AutoMigrate(&model.User{}, &model.Role{}); err != nil {
		t.Fatalf("auto migrate failed: %v", err)
	}

	hashedPwd, _ := model.HashPassword("admin123")
	userAdmin := model.User{
		ID:       1123598821738675200,
		TenantID: "000000",
		Account:  "admin",
		Password: hashedPwd,
		Name:     "系统管理员",
		RealName: "管理员",
		DeptID:   1123598813738675200,
		RoleID:   "1,2",
		Status:   1,
	}
	frozenPwd, _ := model.HashPassword("123456")
	userFrozen := model.User{
		ID:       1123598821738675201,
		TenantID: "000000",
		Account:  "frozen_user",
		Password: frozenPwd,
		Name:     "冻结用户",
		Status:   2,
	}

	ctx := tenant.WithTenant(context.Background(), "000000")
	db.WithContext(ctx).Create(&model.Role{
		ID:        1,
		TenantID:  "000000",
		RoleName:  "超级管理员",
		RoleAlias: "administrator",
		Sort:      1,
	})
	db.WithContext(ctx).Create(&userAdmin)
	db.WithContext(ctx).Create(&userFrozen)

	c := config.Config{
		Auth: config.AuthConfig{
			LegacyUserIdentity: true,
			AccessSecret:       "blade-secret-key-for-test-32bytes",
			AccessExpire:       3600,
			RefreshExpire:      86400,
			Issuer:             "blade",
		},
	}
	c.RestConf = rest.RestConf{
		ServiceConf: service.ServiceConf{Name: "auth-test"},
		Host:        "127.0.0.1",
		Port:        0,
	}
	c.Redis = pkgredis.Config{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	}

	svcCtx := svc.NewServiceContext(c)
	svcCtx.DB = db

	probeServer := rest.MustNewServer(c.RestConf)
	probeServer.AddRoutes(serviceboot.ProbeRoutes(health.NewChecker()))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen grpc failed: %v", err)
	}
	grpcServer := pkgrpc.NewServer()
	authv1.RegisterAuthServiceServer(grpcServer, server.NewAuthServer(svcCtx))
	go func() {
		_ = grpcServer.Serve(lis)
	}()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc failed: %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
		grpcServer.Stop()
		_ = lis.Close()
		probeServer.Stop()
		svcCtx.Close()
		mr.Close()
		pkgredis.SetRedis(nil)
	})

	return authv1.NewAuthServiceClient(conn), probeServer, svcCtx, db
}

func assertGrpcBizCode(t *testing.T, err error, wantCode int) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected grpc error with biz code %d, got nil", wantCode)
	}
	gotCode, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	if !ok || gotCode != wantCode {
		t.Fatalf("expected biz code %d, got ok=%v code=%d err=%v", wantCode, ok, gotCode, err)
	}
}

func TestAuthWorkflow_Integration(t *testing.T) {
	client, probeServer, svcCtx, db := setupAuthIntegration(t)
	ctx := tenant.WithTenant(context.Background(), "000000")

	// 1. Auth HTTP 端口仅暴露探针与指标，业务 HTTP 路由已全部下线返回 404
	{
		for _, path := range []string{"/healthz/live", "/healthz/ready", "/metrics"} {
			rec := httptest.NewRecorder()
			probeServer.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 on probe %s, got %d", path, rec.Code)
			}
		}
		for _, retired := range []string{"/blade-auth/oauth/token", "/blade-auth/oauth/captcha", "/blade-auth/oauth/user-info"} {
			rec := httptest.NewRecorder()
			probeServer.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, retired, nil))
			if rec.Code != http.StatusNotFound {
				t.Fatalf("expected 404 on retired direct HTTP route %s, got %d", retired, rec.Code)
			}
		}
	}

	// 2. GetCaptcha RPC（验证返回无明文数字，且图片解码后尺寸 > 1x1）
	var captchaKey string
	{
		resp, err := client.GetCaptcha(ctx, &authv1.GetCaptchaRequest{})
		if err != nil {
			t.Fatalf("GetCaptcha RPC failed: %v", err)
		}
		if resp.GetCaptchaKey() == "" {
			t.Fatalf("empty captcha_key in response")
		}
		if !strings.HasPrefix(resp.GetImage(), "data:image/png;base64,") {
			t.Fatalf("expected PNG data URL, got: %s", resp.GetImage())
		}
		rawPNG, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(resp.GetImage(), "data:image/png;base64,"))
		if err != nil {
			t.Fatalf("failed to base64 decode captcha image: %v", err)
		}
		imgCfg, err := png.DecodeConfig(bytes.NewReader(rawPNG))
		if err != nil {
			t.Fatalf("failed to decode PNG config: %v", err)
		}
		if imgCfg.Width <= 1 || imgCfg.Height <= 1 {
			t.Fatalf("expected real captcha image > 1x1, got %dx%d", imgCfg.Width, imgCfg.Height)
		}
		captchaKey = resp.GetCaptchaKey()
	}

	rds, _ := pkgredis.GetRedis()
	realCode, _ := rds.GetCtx(context.Background(), pkgcaptcha.CaptchaKeyPrefix+captchaKey)

	// 3. 错误验证码登录返回 xerr.CaptchaError
	_, err := client.Login(ctx, &authv1.LoginRequest{
		TenantId: "000000", Account: "admin", Password: "admin123",
		CaptchaKey: captchaKey, CaptchaCode: "0000_wrong",
	})
	assertGrpcBizCode(t, err, xerr.CaptchaError)

	// 4. 错误密码登录返回 xerr.PasswordError
	_, err = client.Login(ctx, &authv1.LoginRequest{
		TenantId: "000000", Account: "admin", Password: "wrong_pwd",
		CaptchaKey: captchaKey, CaptchaCode: realCode,
	})
	assertGrpcBizCode(t, err, xerr.PasswordError)

	// 5. DB == nil 时登录必须被拒绝（返回 Internal，绝不签发假管理员 Token）
	{
		svcCtx.DB = nil
		resCapNilDB, _ := pkgcaptcha.GenerateCaptcha(context.Background(), time.Minute)
		_, err = client.Login(ctx, &authv1.LoginRequest{
			TenantId: "000000", Account: "admin", Password: "123456",
			CaptchaKey: resCapNilDB.Key, CaptchaCode: resCapNilDB.Code,
		})
		svcCtx.DB = db
		if status.Code(err) != codes.Internal {
			t.Fatalf("expected codes.Internal when DB is nil, got %v (%v)", status.Code(err), err)
		}
	}

	// 6. 真实用户密码正确登录 (admin / admin123)
	resCaptcha, _ := pkgcaptcha.GenerateCaptcha(context.Background(), time.Minute)
	loginResp, err := client.Login(ctx, &authv1.LoginRequest{
		TenantId: "000000", Account: "admin", Password: "admin123",
		CaptchaKey: resCaptcha.Key, CaptchaCode: resCaptcha.Code,
	})
	if err != nil {
		t.Fatalf("expected login success, got %v", err)
	}
	if loginResp.GetTokenResult().GetAccessToken() == "" || loginResp.GetTokenResult().GetRefreshToken() == "" {
		t.Fatalf("unexpected empty tokens: %+v", loginResp)
	}

	// 7. 验证码单次防重放消费：再次使用同一套验证码登录必须拦截
	_, err = client.Login(ctx, &authv1.LoginRequest{
		TenantId: "000000", Account: "admin", Password: "admin123",
		CaptchaKey: resCaptcha.Key, CaptchaCode: resCaptcha.Code,
	})
	assertGrpcBizCode(t, err, xerr.CaptchaError)

	// 8. 已冻结用户拦截
	{
		resCap, _ := pkgcaptcha.GenerateCaptcha(context.Background(), time.Minute)
		_, err = client.Login(ctx, &authv1.LoginRequest{
			TenantId: "000000", Account: "frozen_user", Password: "123456",
			CaptchaKey: resCap.Key, CaptchaCode: resCap.Code,
		})
		assertGrpcBizCode(t, err, xerr.Forbidden)
	}

	// 9. ValidateToken 校验：无令牌拒绝、合法令牌返回 Claims
	if _, err := client.ValidateToken(ctx, &authv1.ValidateTokenRequest{Token: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty token, got %v", status.Code(err))
	}
	valResp, err := client.ValidateToken(ctx, &authv1.ValidateTokenRequest{Token: loginResp.GetTokenResult().GetAccessToken()})
	if err != nil {
		t.Fatalf("ValidateToken failed: %v", err)
	}
	if valResp.GetBladeClaims().GetAccount() != "admin" || valResp.GetBladeClaims().GetRoleName() != "administrator" {
		t.Fatalf("unexpected validated claims: %+v", valResp.GetBladeClaims())
	}

	// 10. RefreshToken 换发及二次重放拦截
	refreshResp, err := client.RefreshToken(ctx, &authv1.RefreshTokenRequest{
		RefreshToken: loginResp.GetTokenResult().GetRefreshToken(),
	})
	if err != nil || refreshResp.GetTokenResult().GetAccessToken() == "" {
		t.Fatalf("RefreshToken failed: resp=%+v err=%v", refreshResp, err)
	}
	_, replayErr := client.RefreshToken(ctx, &authv1.RefreshTokenRequest{
		RefreshToken: loginResp.GetTokenResult().GetRefreshToken(),
	})
	assertGrpcBizCode(t, replayErr, xerr.TokenInvalid)

	// 11. 主动登出吊销闭环：吊销 AccessToken 后 ValidateToken 必须返回 codes.Unauthenticated
	activeAccessToken := refreshResp.GetTokenResult().GetAccessToken()
	logoutResp, err := logic.NewHydraLogic(ctx, svcCtx).AcceptLogoutChallenge(&types.AcceptLogoutChallengeReq{
		AccessToken: "Bearer " + activeAccessToken,
	})
	if err != nil || !logoutResp.Revoked {
		t.Fatalf("expected revoked=true on logout, resp=%+v err=%v", logoutResp, err)
	}
	if _, err := client.ValidateToken(ctx, &authv1.ValidateTokenRequest{Token: activeAccessToken}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated after token logout revocation, got %v (%v)", status.Code(err), err)
	}
}
