package server

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func countPolicyRPCCalls(calls []capturedSettingsCall) int {
	n := 0
	for _, c := range calls {
		if c.method == "GetRuntimeAuthSecurityPolicy" {
			n++
		}
	}
	return n
}

// TestLoginAndUnlock_CoalesceSecurityPolicyRPC 验证单次失败登录（含触发锁定时）仅发起 1 次策略 RPC，
// 且 UnlockAccounts 批量解锁 N 个账号仅发起 1 次策略 RPC（不新增客户端 L1 缓存）。
func TestLoginAndUnlock_CoalesceSecurityPolicyRPC(t *testing.T) {
	s, _, _, _, _, _ := authFixture(t)
	s.svcCtx.Config.Auth.LegacyUserIdentity = true
	fake := fakeSettingsFromServer(t, s)
	fake.setPolicy("100001", 3, 5, 8)
	ctx := tenant.WithTenant(t.Context(), "100001")

	attemptWrong := func() error {
		capPair, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, err)
		_, loginErr := s.Login(ctx, &authv1.LoginRequest{
			TenantId:    "100001",
			Account:     "alice",
			Password:    "wrong-password",
			CaptchaKey:  capPair.Key,
			CaptchaCode: capPair.Code,
		})
		return loginErr
	}

	// 第 1 次失败登录（未达阈值）：IsLocked + RecordFailure 合并为 1 次策略 RPC。
	fake.resetCalls()
	assertBizErrorCode(t, attemptWrong(), xerr.PasswordError)
	require.Equal(t, 1, countPolicyRPCCalls(fake.snapshotCalls()), "单次失败登录必须仅发 1 次 GetRuntimeAuthSecurityPolicy RPC")

	// 第 2 次失败登录（仍未达阈值）：1 次策略 RPC。
	fake.resetCalls()
	assertBizErrorCode(t, attemptWrong(), xerr.PasswordError)
	require.Equal(t, 1, countPolicyRPCCalls(fake.snapshotCalls()))

	// 第 3 次失败登录（触发锁定并调用 FormatLockMessage）：IsLocked + RecordFailure + FormatLockMessage 合并为 1 次策略 RPC。
	fake.resetCalls()
	lockErr := attemptWrong()
	assertBizErrorCode(t, lockErr, xerr.AccountLocked)
	require.Equal(t, 1, countPolicyRPCCalls(fake.snapshotCalls()), "触发锁定的单次失败登录必须仅发 1 次策略 RPC")

	// 已被锁定后的登录拦截（IsLocked + FormatLockMessage）：合并为 1 次策略 RPC。
	fake.resetCalls()
	alreadyLockedErr := attemptWrong()
	assertBizErrorCode(t, alreadyLockedErr, xerr.AccountLocked)
	require.Equal(t, 1, countPolicyRPCCalls(fake.snapshotCalls()))

	// 批量解锁 N=5 个账号（含重复项与空白项）：整批仅发起 1 次策略 RPC。
	fake.resetCalls()
	unlockResp, err := s.UnlockAccounts(ctx, &authv1.UnlockAccountsRequest{
		TenantId: "100001",
		Accounts: []string{"alice", " ALICE ", "", "bob", "carol", "dave", "erin"},
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, unlockResp.GetUnlocked())
	require.Equal(t, 1, countPolicyRPCCalls(fake.snapshotCalls()), "UnlockAccounts 批量解锁 N 个账号必须仅发 1 次策略 RPC")

	// 验证策略无客户端 L1 缓存：变更阈值后下一次请求立即生效。
	fake.setPolicy("100001", 4, 10, 8)
	for i := 0; i < 3; i++ {
		assertBizErrorCode(t, attemptWrong(), xerr.PasswordError)
	}
	updatedLockErr := attemptWrong()
	assertBizErrorCode(t, updatedLockErr, xerr.AccountLocked)
	require.Contains(t, updatedLockErr.Error(), "4 次")
	require.Contains(t, updatedLockErr.Error(), "10 分钟")
}

// TestEmailLoginConfig_PureL2CacheNoDBPingAndFailClosed 验证 GetEmailLoginConfig 接入纯 L2 缓存、
// 移除逐请求 db.PingContext、跨实例共享 L2（无 L1）以及上游故障 fail-closed 且不写入缓存。
func TestEmailLoginConfig_PureL2CacheNoDBPingAndFailClosed(t *testing.T) {
	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

	s1, db1, _, _, _, _ := authFixture(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	s1.svcCtx.Redis = rds
	s1.svcCtx.EmailConfigCache = svc.NewEmailConfigCache(rds)
	fakeMail := newFakeSystemMailClient(true)
	s1.svcCtx.UseMailClient(fakeMail)
	fakeSettings := fakeSettingsFromServer(t, s1)
	fakeSettings.setSwitch("100001", authv1.KeyPasswordResetEnabled, true)

	// 构造共享同一 miniredis 的第二副本 s2，验证纯 L2 跨实例命中（无本地 L1）。
	s2, _, _, _, _, _ := authFixture(t)
	s2.svcCtx.Redis = rds
	s2.svcCtx.EmailConfigCache = svc.NewEmailConfigCache(rds)
	s2.svcCtx.UseMailClient(fakeMail)
	s2.UseSettingsClient(fakeSettings)

	t.Cleanup(func() {
		s1.svcCtx.Close()
		s2.svcCtx.Close()
	})

	const redisKey = "blade:auth:email_cfg:{100001}:v1"

	// 1. 冷请求：调用 1 次 MailService 与 1 次 SettingsService，并回填 L2 Redis（TTL 约 20s）。
	fakeSettings.resetCalls()
	cfg1, err := s1.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfg1.GetEnabled())
	require.True(t, cfg1.GetPasswordResetEnabled())
	require.Equal(t, 1, fakeMail.statusCalls)
	require.Len(t, fakeSettings.snapshotCalls(), 1)
	require.True(t, mr.Exists(redisKey))
	ttl := mr.TTL(redisKey)
	require.Greater(t, ttl, 10*time.Second)
	require.LessOrEqual(t, ttl, 25*time.Second)

	// 2. 验证移除 db.PingContext：即使底层 sql.DB 已关闭，s1/s2 命中 L2 以及冷回源均不依赖 db.PingContext。
	sqlDB1, err := db1.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB1.Close())

	cfgHit1, err := s1.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgHit1.GetEnabled())
	require.True(t, cfgHit1.GetPasswordResetEnabled())

	cfgHit2, err := s2.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgHit2.GetEnabled())
	require.True(t, cfgHit2.GetPasswordResetEnabled())
	require.Equal(t, 1, fakeMail.statusCalls, "纯 L2 命中期间不得再调用 MailService.GetRuntimeStatus")
	require.Len(t, fakeSettings.snapshotCalls(), 1, "纯 L2 命中期间不得再调用 SettingsService")

	// 3. 验证禁用 L1（纯 L2）：删除 Redis 键后 s1 必须立即感知并重新回源（不触发 db.PingContext）。
	mr.Del(redisKey)
	cfgReload, err := s1.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgReload.GetEnabled())
	require.True(t, cfgReload.GetPasswordResetEnabled())
	require.Equal(t, 2, fakeMail.statusCalls, "删除 L2 键后必须立即回源，不能存在 L1 缓存")

	// 4. 上游 MailService 异常 -> fail-closed 且不写入缓存，恢复后立即生效。
	mr.Del(redisKey)
	fakeMail.setStatusErr(status.Error(codes.Unavailable, "mail rpc down"))
	cfgMailErr, err := s1.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.False(t, cfgMailErr.GetEnabled())
	require.False(t, cfgMailErr.GetPasswordResetEnabled())
	require.False(t, mr.Exists(redisKey), "上游 MailService 异常时严禁写入缓存")

	fakeMail.setStatusErr(nil)
	cfgRecovered, err := s1.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgRecovered.GetEnabled())
	require.True(t, cfgRecovered.GetPasswordResetEnabled())
	require.True(t, mr.Exists(redisKey))

	// 5. 上游 SettingsService 异常 -> Enabled=true, PasswordResetEnabled=false（fail-closed），且不写入缓存，恢复后立即生效。
	mr.Del(redisKey)
	fakeSettings.setSwitchErr(status.Error(codes.Unavailable, "settings rpc down"))
	cfgSwitchErr, err := s1.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgSwitchErr.GetEnabled())
	require.False(t, cfgSwitchErr.GetPasswordResetEnabled())
	require.False(t, mr.Exists(redisKey), "上游 SettingsService 异常时严禁写入缓存")

	fakeSettings.setSwitchErr(nil)
	cfgSwitchRecovered, err := s1.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgSwitchRecovered.GetEnabled())
	require.True(t, cfgSwitchRecovered.GetPasswordResetEnabled())
	require.True(t, mr.Exists(redisKey))

	// 6. 校验 NegativeTTL=-1 与 ReadCached 使用：关闭密码找回后（正常业务值 false）可缓存且切租户隔离。
	mr.Del(redisKey)
	fakeSettings.setSwitch("100001", authv1.KeyPasswordResetEnabled, false)
	fakeSettings.resetCalls()
	cfgResetOff, err := s1.GetEmailLoginConfig(ctx, nil)
	require.NoError(t, err)
	require.True(t, cfgResetOff.GetEnabled())
	require.False(t, cfgResetOff.GetPasswordResetEnabled())
	calls := fakeSettings.snapshotCalls()
	require.Len(t, calls, 1)
	require.Equal(t, settings.ReadCached, calls[0].readMode)
	require.True(t, mr.Exists(redisKey))
	// 租户 100002 使用独立键且未受 100001 影响
	fakeSettings.setSwitch("100002", authv1.KeyPasswordResetEnabled, true)
	cfgTenant2, err := s1.GetEmailLoginConfig(tenant.WithTenant(t.Context(), "100002"), nil)
	require.NoError(t, err)
	require.True(t, cfgTenant2.GetEnabled())
	require.True(t, cfgTenant2.GetPasswordResetEnabled())
	require.True(t, mr.Exists("blade:auth:email_cfg:{100002}:v1"))
}
