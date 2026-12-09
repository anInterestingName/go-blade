package logic

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

type stubPasswordResetSettingsRPC struct {
	settingsv1.SettingsServiceClient
}

func (stubPasswordResetSettingsRPC) GetRuntimeSetting(_ context.Context, req *settingsv1.GetRuntimeSettingRequest, _ ...grpc.CallOption) (*settingsv1.GetRuntimeSettingResponse, error) {
	return &settingsv1.GetRuntimeSettingResponse{
		Record: &settingsv1.SettingRecord{
			Key:       req.GetKey(),
			ValueType: settings.TypeBool,
			Source:    settings.SourceExplicit,
			Version:   1,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: true},
		},
	}, nil
}

type noopResetMailSender struct{}

func (noopResetMailSender) Send(context.Context, string, string) error { return nil }

type capturedLock struct {
	table    string
	strength string
}

func openSessionLogicTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "session_logic.db")), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(
		&model.Tenant{},
		&model.User{},
		&model.Role{},
		&model.EmailBinding{},
		&model.EmailFlow{},
		&model.EmailRate{},
		&model.BrowserSession{},
		&model.ConsumedSessionCredential{},
	))
	return db
}

// TestLockSessionOwnerAndPasswordResetTenantUseForShare 验证 lockSessionOwner 与 SendPasswordResetCode 对 blade_tenant 生成 FOR SHARE。
func TestLockSessionOwnerAndPasswordResetTenantUseForShare(t *testing.T) {
	db := openSessionLogicTestDB(t)
	var locks []capturedLock
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:capture_lock", func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok {
				locks = append(locks, capturedLock{table: tx.Statement.Table, strength: lk.Strength})
			}
		}
	}))

	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", Status: 1}).Error)
	hash, err := model.HashPassword("safe-password")
	require.NoError(t, err)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{
		ID:       1,
		TenantID: "100001",
		Account:  "reset-user@example.test",
		Email:    "reset-user@example.test",
		Password: hash,
		Name:     "ResetUser",
		Status:   1,
	}).Error)

	// 1. 验证 lockSessionOwner 对 blade_tenant 使用 SHARE、对 blade_user 使用 UPDATE。
	locks = nil
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		_, _, txErr := lockSessionOwner(ctx, tx, "100001", 1)
		return txErr
	})
	require.NoError(t, err)
	require.Equal(t, []capturedLock{
		{table: "blade_tenant", strength: "SHARE"},
		{table: "blade_user", strength: "UPDATE"},
	}, locks)

	// 2. 验证 SendPasswordResetCode 对 blade_tenant 使用 SHARE（非 UPDATE）。
	var cfg config.Config
	cfg.Auth.LegacyUserIdentity = true
	cfg.Email = mail.Config{Enabled: true, HMACSecret: strings.Repeat("h", 32)}
	dispatcher := mail.NewDispatcher(noopResetMailSender{})
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = dispatcher.Close(closeCtx)
	})
	svcCtx := &svc.ServiceContext{
		Config:         cfg,
		DB:             db,
		SettingsClient: settings.NewClient(stubPasswordResetSettingsRPC{}, settings.ClientConfig{}),
		MailSender:     noopResetMailSender{},
		MailQueue:      dispatcher,
	}

	captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	locks = nil
	resp, err := NewEmailLogic(svcCtx).SendPasswordResetCode(ctx, &authv1.SendPasswordResetCodeRequest{
		Email:       "reset-user@example.test",
		CaptchaKey:  captcha.Key,
		CaptchaCode: captcha.Code,
		ClientIp:    "192.0.2.10",
	})
	require.NoError(t, err)
	require.True(t, resp.GetAccepted())
	require.Contains(t, locks, capturedLock{table: "blade_tenant", strength: "SHARE"})
	require.NotContains(t, locks, capturedLock{table: "blade_tenant", strength: "UPDATE"})
}

// TestUseCredentialFastFailSkipsUserAndIsLocked 验证绝对过期/已吊销/非宽限期不匹配凭据不查询 blade_user 与 IsLocked，且保留重放吊销与错误码语义。
func TestUseCredentialFastFailSkipsUserAndIsLocked(t *testing.T) {
	mr := miniredis.RunT(t)
	pkgredis.SetRedis(zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType}))
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	db := openSessionLogicTestDB(t)
	var preUserQueries int
	var lockingQueries int
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:count_user_and_locks", func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		_, hasFor := tx.Statement.Clauses["FOR"]
		if tx.Statement.Table == "blade_user" && !hasFor {
			preUserQueries++
		}
		if hasFor {
			lockingQueries++
		}
	}))

	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", Status: 1}).Error)
	hash, err := model.HashPassword("safe-password")
	require.NoError(t, err)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{
		ID:       1,
		TenantID: "100001",
		Account:  "alice",
		Password: hash,
		Name:     "Alice",
		Status:   1,
	}).Error)

	handler, err := jwt.NewJWTHandler(strings.Repeat("x", 32), time.Hour, 24*time.Hour, "blade")
	require.NoError(t, err)

	now := time.Unix(1700000000, 0)
	var cfg config.Config
	cfg.Auth.BrowserSessionEnabled = true
	svcCtx := &svc.ServiceContext{
		Config:        cfg,
		DB:            db,
		JWTHandler:    handler,
		LoginFailures: svc.NewLoginFailureStore(),
		SessionClock:  func() time.Time { return now },
	}
	bs := NewBrowserSessionLogic(svcCtx)

	resetCounters := func() int {
		preUserQueries = 0
		lockingQueries = 0
		return mr.Server().TotalCommands()
	}

	seedSession := func(id string, absExp, revokedAt, graceUntil int64, curSecret, prevSecret string) (string, string) {
		prevDigest := ""
		if prevSecret != "" {
			prevDigest = sessionDigest(prevSecret)
		}
		row := model.BrowserSession{
			ID:                   id,
			FamilyID:             "fam-" + id,
			OwnerTenant:          "100001",
			UserID:               1,
			AuthenticationMethod: "password",
			AuthenticatedAt:      now.Unix() - 100,
			AbsoluteExpiresAt:    absExp,
			LastUsedAt:           now.Unix() - 10,
			PolicyVersion:        1,
			PasswordDigest:       sessionDigest(hash),
			CredentialDigest:     sessionDigest(curSecret),
			PrevCredentialDigest: prevDigest,
			GraceUntil:           graceUntil,
			RevokedAt:            revokedAt,
			Version:              1,
		}
		require.NoError(t, db.Create(&row).Error)
		return id + "." + curSecret, id + "." + prevSecret
	}

	// 1. 绝对过期的当前凭据：返回 TokenExpired，不查 blade_user、不调用 IsLocked、不开锁事务。
	expiredID := strings.Repeat("1", 64)
	expiredCur, _ := seedSession(expiredID, now.Unix(), 0, 0, strings.Repeat("a", 64), "")
	beforeRedis := resetCounters()
	_, err = bs.Refresh(ctx, &authv1.BrowserSessionCredentialRequest{Credential: expiredCur})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	bizCode, _, isBiz := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, isBiz)
	require.Equal(t, xerr.TokenExpired, bizCode)
	require.Zero(t, preUserQueries)
	require.Zero(t, lockingQueries)
	require.Equal(t, beforeRedis, mr.Server().TotalCommands())

	// 2. 已吊销但未过期的当前凭据：返回 Unauthenticated（非 TokenExpired），不查 blade_user、不调用 IsLocked、不开锁事务。
	revokedID := strings.Repeat("2", 64)
	revokedCur, _ := seedSession(revokedID, now.Unix()+3600, now.Unix()-5, 0, strings.Repeat("b", 64), "")
	beforeRedis = resetCounters()
	_, err = bs.Refresh(ctx, &authv1.BrowserSessionCredentialRequest{Credential: revokedCur})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, _, isBiz = xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.False(t, isBiz)
	require.Zero(t, preUserQueries)
	require.Zero(t, lockingQueries)
	require.Equal(t, beforeRedis, mr.Server().TotalCommands())

	// 3. 已吊销且绝对过期的当前凭据：保持与事务内 L352 优先于 L356 一致，返回 TokenExpired，不查 blade_user/IsLocked。
	revokedExpID := strings.Repeat("3", 64)
	revokedExpCur, _ := seedSession(revokedExpID, now.Unix()-1, now.Unix()-5, 0, strings.Repeat("c", 64), "")
	beforeRedis = resetCounters()
	_, err = bs.Refresh(ctx, &authv1.BrowserSessionCredentialRequest{Credential: revokedExpCur})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	bizCode, _, isBiz = xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, isBiz)
	require.Equal(t, xerr.TokenExpired, bizCode)
	require.Zero(t, preUserQueries)
	require.Zero(t, lockingQueries)
	require.Equal(t, beforeRedis, mr.Server().TotalCommands())

	// 4. 非宽限期未知凭据（不在 ConsumedSessionCredential 中）：直接拒绝，不查 blade_user、不调用 IsLocked、不开锁事务。
	activeID := strings.Repeat("4", 64)
	curCred, _ := seedSession(activeID, now.Unix()+3600, 0, 0, strings.Repeat("d", 64), "")
	unknownCred := activeID + "." + strings.Repeat("e", 64)
	beforeRedis = resetCounters()
	_, err = bs.Refresh(ctx, &authv1.BrowserSessionCredentialRequest{Credential: unknownCred})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Zero(t, preUserQueries)
	require.Zero(t, lockingQueries)
	require.Equal(t, beforeRedis, mr.Server().TotalCommands())

	// 5. 非宽限期已消费重放凭据（在 ConsumedSessionCredential 中）：不查 blade_user/IsLocked，但仍须进入事务吊销整个会话族。
	consumedSecret := strings.Repeat("f", 64)
	require.NoError(t, db.Create(&model.ConsumedSessionCredential{
		SessionID: activeID,
		Digest:    sessionDigest(consumedSecret),
		ExpiresAt: now.Unix() + 3600,
	}).Error)
	beforeRedis = resetCounters()
	_, err = bs.Refresh(ctx, &authv1.BrowserSessionCredentialRequest{Credential: activeID + "." + consumedSecret})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Zero(t, preUserQueries, "已消费重放凭据无须预查询 blade_user")
	require.Equal(t, beforeRedis, mr.Server().TotalCommands(), "已消费重放凭据无须调用 IsLocked")
	require.Greater(t, lockingQueries, 0, "已消费重放凭据必须进入事务执行加锁吊销")
	var revokedRow model.BrowserSession
	require.NoError(t, db.Where("id = ?", activeID).First(&revokedRow).Error)
	require.NotZero(t, revokedRow.RevokedAt, "重放已消费凭据必须撤销会话族")

	// 6. 对照组：有效当前凭据必须查询 blade_user 并触发 IsLocked（且后续有效刷新成功）。
	validID := strings.Repeat("5", 64)
	validCur, _ := seedSession(validID, now.Unix()+3600, 0, 0, strings.Repeat("9", 64), "")
	beforeRedis = resetCounters()
	res, err := bs.Refresh(ctx, &authv1.BrowserSessionCredentialRequest{Credential: validCur})
	require.NoError(t, err)
	require.NotEmpty(t, res.Credential)
	require.Equal(t, 1, preUserQueries)
	require.Greater(t, mr.Server().TotalCommands(), beforeRedis)
	_ = curCred
}
