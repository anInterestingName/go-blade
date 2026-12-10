package logic

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/cache"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type testEmailSink struct {
	lastTo   string
	lastCode string
}

func (s *testEmailSink) Send(_ context.Context, to, code string) error {
	s.lastTo = to
	s.lastCode = code
	return nil
}

func newEmailRateTestFixture(t *testing.T, withRedis bool) (*EmailLogic, *miniredis.Miniredis, *testEmailSink) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "email_rate_test.db")), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.EmailBinding{}, &model.EmailCode{}, &model.EmailRate{}, &model.EmailFlow{}, &model.EmailRecovery{}))

	var mr *miniredis.Miniredis
	var rds *zeroredis.Redis
	if withRedis {
		mr = miniredis.RunT(t)
		rds = zeroredis.New(mr.Addr())
	}

	sink := &testEmailSink{}
	svcCtx := &svc.ServiceContext{
		DB:            db,
		Redis:         rds,
		MailSender:    sink,
		LoginFailures: svc.NewLoginFailureStore(),
		Config: config.Config{
			Auth: config.AuthConfig{
				PasswordEmailRequired: true,
				AccessSecret:          strings.Repeat("a", 32),
				Issuer:                "blade",
			},
			Email: mail.Config{
				Enabled:    true,
				HMACSecret: strings.Repeat("k", 32),
			},
		},
	}
	return NewEmailLogic(svcCtx), mr, sink
}

func TestLimitEmailRate_RedisScriptRunCtx_WindowAndLimits(t *testing.T) {
	logic, mr, _ := newEmailRateTestFixture(t, true)
	ctx := tenant.WithTenant(context.Background(), "100001")
	now := int64(1_800_000_000)

	// 1. 邮件发送窗口（60s 内最多 1 次）：第一次允许，保留精确 expires_at，不写入 DB
	require.NoError(t, logic.limitEmailRate(ctx, "user@example.test", "192.0.2.1", emailRateAll, now))

	var dbCount int64
	require.NoError(t, logic.svcCtx.DB.WithContext(ctx).Model(&model.EmailRate{}).Count(&dbCount).Error)
	assert.Zero(t, dbCount, "Redis 开启时限流计数不得写入数据库 blade_auth_email_rate")

	emailHash := logic.emailHash("100001", "email", "user@example.test")
	redisKey := emailRateRedisKey(emailHash)
	require.True(t, mr.Exists(redisKey))
	assert.Equal(t, "1", mr.HGet(redisKey, "count"))
	assert.Equal(t, strconv.FormatInt(now+emailRecipientWindowSeconds, 10), mr.HGet(redisKey, "expires_at"))
	assert.True(t, mr.TTL(redisKey) > 0)

	// 2. 同一窗口内 10 秒后重试：触发 TooManyRequests，且原 expires_at 不被顺延
	err := logic.limitEmailRate(ctx, "user@example.test", "192.0.2.1", emailRateRecipient, now+10)
	require.Error(t, err)
	bizCode, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, ok)
	assert.Equal(t, xerr.TooManyRequests, bizCode)
	assert.Equal(t, "2", mr.HGet(redisKey, "count"))
	assert.Equal(t, strconv.FormatInt(now+emailRecipientWindowSeconds, 10), mr.HGet(redisKey, "expires_at"))

	// 3. 到达/超过 expires_at（now + 60）后自动重置窗口并重新计数
	require.NoError(t, logic.limitEmailRate(ctx, "user@example.test", "192.0.2.1", emailRateRecipient, now+emailRecipientWindowSeconds))
	assert.Equal(t, "1", mr.HGet(redisKey, "count"))
	assert.Equal(t, strconv.FormatInt(now+2*emailRecipientWindowSeconds, 10), mr.HGet(redisKey, "expires_at"))

	// 4. IP 尝试窗口（3600s 内最多 20 次）
	for i := 0; i < 20; i++ {
		require.NoError(t, logic.limitEmailRate(ctx, "", "198.51.100.7", emailRateAttempts, now+int64(i)))
	}
	ipErr := logic.limitEmailRate(ctx, "", "198.51.100.7", emailRateAttempts, now+21)
	require.Error(t, ipErr)
	ipBiz, _, ok := xerr.ParseGrpcBizError(status.Convert(ipErr).Message())
	require.True(t, ok)
	assert.Equal(t, xerr.TooManyRequests, ipBiz)
}

func TestSendFlow_RedisRetryAfterSeconds_And_EnrollConditionalRelease(t *testing.T) {
	logic, mr, sink := newEmailRateTestFixture(t, true)
	ctx := tenant.WithTenant(context.Background(), "100001")

	hash, err := model.HashPassword("safe-password")
	require.NoError(t, err)
	require.NoError(t, logic.svcCtx.DB.WithContext(ctx).Create(&model.User{
		ID:       1,
		TenantID: "100001",
		Account:  "alice",
		Password: hash,
		Status:   1,
	}).Error)
	require.NoError(t, logic.svcCtx.DB.WithContext(ctx).Create(&model.User{
		ID:       2,
		TenantID: "100001",
		Account:  "bob",
		Password: hash,
		Status:   1,
	}).Error)

	sendEnroll := func(account, email, txToken string) (*authv1.EmailCodeResponse, error) {
		capRes, capErr := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, capErr)
		return logic.sendFlow(ctx, &authv1.SendEmailCodeRequest{
			Purpose:     "enroll",
			Account:     account,
			Email:       email,
			Password:    "safe-password",
			CaptchaKey:  capRes.Key,
			CaptchaCode: capRes.Code,
			ClientIp:    "192.0.2.10",
			Transaction: txToken,
		})
	}

	// 1. 首次发起 enroll，Redis 写入 60s 窗口，返回 RetryAfterSeconds=60
	startResp, err := sendEnroll("alice", "first@example.test", "")
	require.NoError(t, err)
	require.Len(t, startResp.Transaction, 64)
	assert.EqualValues(t, 60, startResp.RetryAfterSeconds)
	aliceCode := sink.lastCode
	require.Len(t, aliceCode, 6)

	// 2. 在冷却期内携带 Transaction 恢复流程，精确从 Redis 读取剩余秒数
	rateKey := emailRateRedisKey(logic.emailHash("100001", "email", "first@example.test"))
	storedExp, parseErr := strconv.ParseInt(mr.HGet(rateKey, "expires_at"), 10, 64)
	require.NoError(t, parseErr)
	// 将 Redis 中的 expires_at 调小 25s，模拟已经过去 25s
	mr.HSet(rateKey, "expires_at", strconv.FormatInt(storedExp-25, 10))

	resumed, err := sendEnroll("alice", "first@example.test", startResp.Transaction)
	require.NoError(t, err)
	assert.True(t, resumed.Reused)
	assert.Equal(t, startResp.Transaction, resumed.Transaction)
	assert.True(t, resumed.RetryAfterSeconds >= 33 && resumed.RetryAfterSeconds <= 36,
		"RetryAfterSeconds 应精确反映 Redis 剩余冷却秒数，got=%d", resumed.RetryAfterSeconds)

	// 恢复原 expires_at 以便下一步测试条件释放匹配
	mr.HSet(rateKey, "expires_at", strconv.FormatInt(storedExp, 10))

	// 3. 当 Redis 存在一个更新的发送窗口（expires_at 不匹配）时，alice 完成 enroll 绝不能删除该较新窗口
	mr.HSet(rateKey, "expires_at", strconv.FormatInt(storedExp+61, 10))
	_, _, err = logic.consumeFlow(ctx, &authv1.VerifyEmailCodeRequest{
		Purpose:     "enroll",
		Account:     "alice",
		Password:    "safe-password",
		Transaction: startResp.Transaction,
		Code:        aliceCode,
	}, "")
	require.NoError(t, err)
	require.True(t, mr.Exists(rateKey), "较新发送窗口 expires_at 不匹配时不得被旧绑定码释放")
	assert.Equal(t, strconv.FormatInt(storedExp+61, 10), mr.HGet(rateKey, "expires_at"))

	// 4. 当 Redis 窗口 expires_at 精确匹配绑定码签发窗口时，bob 完成 enroll 应条件删除该窗口，允许立即再发信
	mr.Del(rateKey)
	bobStart, err := sendEnroll("bob", "second@example.test", "")
	require.NoError(t, err)
	bobCode := sink.lastCode
	bobRateKey := emailRateRedisKey(logic.emailHash("100001", "email", "second@example.test"))
	require.True(t, mr.Exists(bobRateKey))

	_, _, err = logic.consumeFlow(ctx, &authv1.VerifyEmailCodeRequest{
		Purpose:     "enroll",
		Account:     "bob",
		Password:    "safe-password",
		Transaction: bobStart.Transaction,
		Code:        bobCode,
	}, "")
	require.NoError(t, err)
	assert.False(t, mr.Exists(bobRateKey), "匹配签发窗口的 enroll 完成后应释放 Redis 收件箱限流键")

	// 释放后可立即发送登录验证码
	capRes, capErr := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, capErr)
	loginResp, err := logic.sendFlow(ctx, &authv1.SendEmailCodeRequest{
		Purpose:     "login",
		Account:     "bob",
		Password:    "safe-password",
		CaptchaKey:  capRes.Key,
		CaptchaCode: capRes.Code,
		ClientIp:    "192.0.2.10",
	})
	require.NoError(t, err)
	assert.Equal(t, "verify", loginResp.NextAction)
	assert.EqualValues(t, 60, loginResp.RetryAfterSeconds)
}

func TestLimitEmailRate_DBFallbackWhenRedisNil(t *testing.T) {
	logic, _, _ := newEmailRateTestFixture(t, false)
	ctx := tenant.WithTenant(context.Background(), "100001")
	now := int64(1_800_000_000)

	require.NoError(t, logic.limitEmailRate(ctx, "fallback@example.test", "192.0.2.99", emailRateAll, now))
	var count int64
	require.NoError(t, logic.svcCtx.DB.WithContext(ctx).Model(&model.EmailRate{}).Count(&count).Error)
	assert.Equal(t, int64(3), count, "Redis == nil 时应回退数据库写入 3 条限流记录")

	exp, err := logic.readEmailRecipientRateExpiresAt(ctx, logic.svcCtx.DB.WithContext(ctx), "100001", "fallback@example.test")
	require.NoError(t, err)
	assert.Equal(t, now+emailRecipientWindowSeconds, exp)

	err = logic.limitEmailRate(ctx, "fallback@example.test", "192.0.2.99", emailRateRecipient, now+5)
	require.Error(t, err)
	bizCode, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, ok)
	assert.Equal(t, xerr.TooManyRequests, bizCode)

	// Redis 与 DB 均缺失时返回 Unavailable
	noDeps := NewEmailLogic(&svc.ServiceContext{})
	depErr := noDeps.limitEmailRate(ctx, "fallback@example.test", "192.0.2.99", emailRateAll, now)
	require.Error(t, depErr)
	assert.Equal(t, codes.Unavailable, status.Code(depErr))
}

func TestRegistrationCheckRate_RedisZeroDBWrites(t *testing.T) {
	emailLogic, mr, _ := newEmailRateTestFixture(t, true)
	ctx := tenant.WithTenant(context.Background(), "100001")
	reg := NewRegisterLogic(ctx, emailLogic.svcCtx)

	for i := 0; i < 30; i++ {
		require.NoError(t, reg.registrationCheckRate(ctx, "198.51.100.88"))
	}

	var dbCount int64
	require.NoError(t, emailLogic.svcCtx.DB.WithContext(ctx).Model(&model.EmailRate{}).Count(&dbCount).Error)
	assert.Zero(t, dbCount, "P1-10: 启用 Redis 时 registrationCheckRate 不得写入数据库 blade_auth_email_rate")

	ipKey := emailRateRedisKey(emailLogic.emailHash("registration-check", "100001", "198.51.100.88"))
	require.True(t, mr.Exists(ipKey))
	assert.Equal(t, "30", mr.HGet(ipKey, "count"))

	rateErr := reg.registrationCheckRate(ctx, "198.51.100.88")
	require.Error(t, rateErr)
	var biz *xerr.CodeError
	require.ErrorAs(t, rateErr, &biz)
	assert.Equal(t, xerr.TooManyRequests, biz.GetCode())
}

func TestConsumeFlow_BindEmailInvalidatesSystemAndGatewayUserCaches(t *testing.T) {
	logic, _, sink := newEmailRateTestFixture(t, true)
	ctx := tenant.WithTenant(context.Background(), "100001")

	hash, err := model.HashPassword("safe-password")
	require.NoError(t, err)
	require.NoError(t, logic.svcCtx.DB.WithContext(ctx).Create(&model.User{
		ID:       1,
		TenantID: "100001",
		Account:  "alice",
		Password: hash,
		Status:   1,
	}).Error)

	// 在共享 miniredis 中预热与 System(system:rbac) 和 Gateway(gateway:user_id) 同键空间的用户缓存。
	sysCache := cache.NewCache[string](cache.Options{
		Service:            "system",
		Domain:             "rbac",
		Namespace:          "system:rbac",
		EnableGlobalEpoch:  true,
		DefaultTTL:         time.Minute,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             logic.svcCtx.Redis,
	})
	gwCache := cache.NewCache[string](cache.Options{
		Service:            "gateway",
		Domain:             "user_id",
		Namespace:          "gateway:user_identity",
		EnableGlobalEpoch:  true,
		DefaultTTL:         time.Minute,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             logic.svcCtx.Redis,
	})
	_, err = sysCache.GetOrLoadInScopeWithGeneration(ctx, "100001", "1", time.Minute, func(context.Context) (string, error) {
		return "alice-old-rbac", nil
	})
	require.NoError(t, err)
	_, err = gwCache.GetOrLoadInScopeWithGeneration(ctx, "100001", "1", time.Minute, func(context.Context) (string, error) {
		return "alice-old-gw", nil
	})
	require.NoError(t, err)

	capRes, capErr := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, capErr)
	startResp, err := logic.sendFlow(ctx, &authv1.SendEmailCodeRequest{
		Purpose:     "enroll",
		Account:     "alice",
		Email:       "alice.bound@example.test",
		Password:    "safe-password",
		CaptchaKey:  capRes.Key,
		CaptchaCode: capRes.Code,
		ClientIp:    "192.0.2.44",
	})
	require.NoError(t, err)

	_, _, err = logic.consumeFlow(ctx, &authv1.VerifyEmailCodeRequest{
		Purpose:     "enroll",
		Account:     "alice",
		Password:    "safe-password",
		Transaction: startResp.Transaction,
		Code:        sink.lastCode,
	}, "")
	require.NoError(t, err)

	_, hitSys, err := sysCache.GetInScope(ctx, "100001", "1")
	require.NoError(t, err)
	assert.False(t, hitSys, "P1-6: 邮箱绑定完成后必须立即失效 System(system:rbac) 单用户缓存")
	_, hitGW, err := gwCache.GetInScope(ctx, "100001", "1")
	require.NoError(t, err)
	assert.False(t, hitGW, "P1-6: 邮箱绑定完成后必须立即失效 Gateway(gateway:user_id) 单用户缓存")
}
