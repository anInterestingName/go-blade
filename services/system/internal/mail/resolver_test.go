package mail

import (
	"strings"
	"testing"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

func TestResolver_TwoTierPolicyEnvFallbackAndCacheInvalidation(t *testing.T) {
	t.Setenv("SMTP_HOST", "smtp.fallback.example.com")
	t.Setenv("SMTP_PORT", "587")
	t.Setenv("SMTP_USERNAME", "fallback-user")
	t.Setenv("SMTP_PASSWORD", "fallback-secret-never-in-redis")
	t.Setenv("SMTP_FROM", "fallback@example.com")
	t.Setenv("SMTP_FROM_NAME", "Platform Fallback")

	env := newMailTestEnv(t)
	platCtx := actorCtx("000000", 1, "platform-admin")
	tenantCtx := actorCtx("100001", 2, "tenant-admin")

	// 1. 平台管理租户 000000 默认 CUSTOM，无数据库活跃通道时只读回退 ENV_FALLBACK。
	platOv, err := env.svc.GetMailOverview(platCtx, "000000", pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.True(t, platOv.GetIsPlatformTenant())
	require.Equal(t, pkgmail.ChannelModeCustom, platOv.GetChannelMode())
	require.Equal(t, pkgmail.SourceEnvFallback, platOv.GetEffectiveSource())
	require.True(t, platOv.GetReady())
	require.True(t, platOv.GetKeyringReady())
	require.True(t, platOv.GetEnvFallbackConfigured())
	require.True(t, platOv.GetEffectiveSummary().GetReadOnly())
	require.Equal(t, int64(0), platOv.GetEffectiveSummary().GetChannelId())
	require.Equal(t, "smtp.fallback.example.com", platOv.GetEffectiveSummary().GetHost())
	require.NotEmpty(t, platOv.GetPresets())

	// 平台管理租户禁止设置为 INHERIT_PLATFORM。
	_, err = env.svc.UpdateMailPolicy(platCtx, "000000", pkgmail.ChannelModeInheritPlatform, 0, pkgmail.LocaleZHCN)
	assertBizCode(t, err, xerr.RequestParamError)

	// 2. 非管理租户默认 INHERIT_PLATFORM：可继承平台通道，但概览中严禁暴露平台 000000 的主机、端口或通道 ID。
	tOv, err := env.svc.GetMailOverview(tenantCtx, "100001", pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.False(t, tOv.GetIsPlatformTenant())
	require.Equal(t, pkgmail.ChannelModeInheritPlatform, tOv.GetChannelMode())
	require.Equal(t, pkgmail.SourceInheritPlatform, tOv.GetEffectiveSource())
	require.True(t, tOv.GetReady())
	require.False(t, tOv.GetEnvFallbackConfigured())
	require.True(t, tOv.GetEffectiveSummary().GetReadOnly())
	require.Zero(t, tOv.GetEffectiveSummary().GetChannelId())
	require.Empty(t, tOv.GetEffectiveSummary().GetHost())
	require.Zero(t, tOv.GetEffectiveSummary().GetPort())
	require.Empty(t, tOv.GetEffectiveSummary().GetFromAddress())

	// 校验 Redis 缓存已落入、TTL <= 30s 且绝不含任何凭据明文。
	keys := env.mr.Keys()
	var resolvedDataKeys int
	for _, k := range keys {
		if strings.HasPrefix(k, "blade:system:mail_resolved:") {
			val, getErr := env.mr.Get(k)
			require.NoError(t, getErr)
			require.NotContains(t, val, "fallback-secret-never-in-redis")
			if !strings.HasSuffix(k, ":gen") && !strings.HasSuffix(k, ":epoch") {
				resolvedDataKeys++
				ttl := env.mr.TTL(k)
				require.Greater(t, ttl, time.Duration(0))
				require.LessOrEqual(t, ttl, 30*time.Second)
			}
		}
	}
	require.GreaterOrEqual(t, resolvedDataKeys, 1)

	// 3. 平台 000000 新增并启用 RESEND_API 通道后，000000 立即切换为 CUSTOM，且继承租户 100001 立即感知（缓存即时失效）。
	platCh, err := env.svc.SaveChannel(platCtx, "000000", &mailv1.SaveMailChannelRequest{
		Name:        "Platform Resend API",
		Provider:    pkgmail.ProviderResendAPI,
		Secret:      "re_platform_secret_must_not_cache",
		FromAddress: "platform@example.com",
	})
	require.NoError(t, err)
	_, err = env.svc.ActivateChannel(platCtx, "000000", snowflake.ID(platCh.GetId()), platCh.GetRevision())
	require.NoError(t, err)

	platOvAfter, err := env.svc.GetMailOverview(platCtx, "000000", pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.Equal(t, pkgmail.SourceCustom, platOvAfter.GetEffectiveSource())
	require.Equal(t, platCh.GetId(), platOvAfter.GetEffectiveSummary().GetChannelId())
	require.Equal(t, pkgmail.ProviderResendAPI, platOvAfter.GetEffectiveSummary().GetProvider())

	tOvAfter, err := env.svc.GetMailOverview(tenantCtx, "100001", pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.Equal(t, pkgmail.SourceInheritPlatform, tOvAfter.GetEffectiveSource())
	require.Equal(t, pkgmail.ProviderResendAPI, tOvAfter.GetEffectiveSummary().GetProvider())
	require.Zero(t, tOvAfter.GetEffectiveSummary().GetChannelId())
	require.Empty(t, tOvAfter.GetEffectiveSummary().GetHost())

	// 再次校验全部 Redis 键值均不含平台通道凭据。
	for _, k := range env.mr.Keys() {
		if strings.HasPrefix(k, "blade:system:mail_resolved:") {
			val, getErr := env.mr.Get(k)
			require.NoError(t, getErr)
			require.NotContains(t, val, "re_platform_secret_must_not_cache")
		}
	}

	// 4. 非管理租户切换至 CUSTOM 但未启用本租户通道 -> 严格 Fail-Closed（UNCONFIGURED / 48401），绝不回退平台或 ENV。
	tCustomOv, err := env.svc.UpdateMailPolicy(tenantCtx, "100001", pkgmail.ChannelModeCustom, 0, pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.Equal(t, pkgmail.ChannelModeCustom, tCustomOv.GetChannelMode())
	require.Equal(t, int64(1), tCustomOv.GetPolicyRevision())
	require.Equal(t, pkgmail.SourceUnconfigured, tCustomOv.GetEffectiveSource())
	require.False(t, tCustomOv.GetReady())

	resolvedFailClosed, err := env.svc.ResolveEffectiveChannel(tenantCtx, "100001")
	require.NoError(t, err)
	_, _, openErr := env.svc.OpenResolvedChannelConfig(tenantCtx, resolvedFailClosed)
	assertBizCode(t, openErr, xerr.MailUnavailable)

	// 过期 revision 更新策略 -> 48403。
	_, err = env.svc.UpdateMailPolicy(tenantCtx, "100001", pkgmail.ChannelModeDisabled, 0, pkgmail.LocaleZHCN)
	assertBizCode(t, err, xerr.MailChannelConflict)

	// 5. 切换至 DISABLED -> DISABLED，不可发信。
	tDisabledOv, err := env.svc.UpdateMailPolicy(tenantCtx, "100001", pkgmail.ChannelModeDisabled, 1, pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.Equal(t, pkgmail.SourceDisabled, tDisabledOv.GetEffectiveSource())
	require.False(t, tDisabledOv.GetReady())

	// 6. 平台 000000 停用后，回切 INHERIT_PLATFORM 的普通租户应立即可见 UNCONFIGURED。
	_, err = env.svc.UpdateMailPolicy(tenantCtx, "100001", pkgmail.ChannelModeInheritPlatform, tDisabledOv.GetPolicyRevision(), pkgmail.LocaleZHCN)
	require.NoError(t, err)
	_, err = env.svc.UpdateMailPolicy(platCtx, "000000", pkgmail.ChannelModeDisabled, 0, pkgmail.LocaleZHCN)
	require.NoError(t, err)

	tInheritedWhenPlatDisabled, err := env.svc.GetMailOverview(tenantCtx, "100001", pkgmail.LocaleZHCN)
	require.NoError(t, err)
	require.Equal(t, pkgmail.SourceUnconfigured, tInheritedWhenPlatDisabled.GetEffectiveSource())
	require.False(t, tInheritedWhenPlatDisabled.GetReady())

	// 7. 验证 Redis 缓存命中与主动失效收敛：旁路修改 DB 在失效前命中旧缓存，调用 InvalidateTenantCache 后立即加载新值。
	_, err = env.svc.UpdateMailPolicy(platCtx, "000000", pkgmail.ChannelModeCustom, 1, pkgmail.LocaleZHCN)
	require.NoError(t, err)
	cachedBefore, err := env.svc.ResolveEffectiveChannel(platCtx, "000000")
	require.NoError(t, err)
	require.Equal(t, "Platform Resend API", cachedBefore.ChannelName)

	require.NoError(t, env.db.WithContext(mailDBCtx(platCtx, "000000")).
		Model(&ChannelModel{}).
		Where("id = ?", snowflake.ID(platCh.GetId())).
		Update("name", "OutOfBand Renamed").Error)

	// 未失效前命中 Redis 缓存仍返回旧名称。
	cachedHit, err := env.svc.ResolveEffectiveChannel(platCtx, "000000")
	require.NoError(t, err)
	require.Equal(t, "Platform Resend API", cachedHit.ChannelName)

	// 失效后立即回源 DB 读取新名称。
	env.svc.InvalidateTenantCache(platCtx, "000000")
	afterInv, err := env.svc.ResolveEffectiveChannel(platCtx, "000000")
	require.NoError(t, err)
	require.Equal(t, "OutOfBand Renamed", afterInv.ChannelName)
}
