package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/conf"
)

// TestConfig_LoadAllEnvironmentYAMLs 验证嵌入式 BaseServiceConfig/RPCServiceConfig 能无损反序列化全套环境 YAML。
func TestConfig_LoadAllEnvironmentYAMLs(t *testing.T) {
	t.Setenv(pkgconfig.EnvDatabaseDSN, "postgres://blade:secret@127.0.0.1:5432/blade?sslmode=disable")
	root := filepath.Join("..", "..", "..", "..", "deploy", "nacos")
	for _, tc := range []struct {
		env, profile, bootstrap string
	}{
		{"compose", "dev", "bootstrap-dev.yaml"},
		{"dev", "dev", "bootstrap-dev.yaml"},
		{"prod", "prod", "bootstrap-prod.yaml"},
	} {
		t.Run(tc.env, func(t *testing.T) {
			commonRaw, err := os.ReadFile(filepath.Join(root, tc.env, "blade-common-"+tc.profile+".yaml"))
			require.NoError(t, err)
			svcRaw, err := os.ReadFile(filepath.Join(root, tc.env, "system-api-"+tc.profile+".yaml"))
			require.NoError(t, err)
			client := pkgconfig.NewMemoryNacosClient(map[string]string{
				"DEFAULT_GROUP:blade-common-" + tc.profile + ".yaml": string(commonRaw),
				"DEFAULT_GROUP:system-api-" + tc.profile + ".yaml":   string(svcRaw),
			})
			var cfg Config
			err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, tc.bootstrap), "nacos", "system", &cfg, pkgconfig.WithClient(client))
			require.NoError(t, err)
			require.Equal(t, "system-api", cfg.Name)
			require.Equal(t, "0.0.0.0:9002", cfg.RpcServer.ListenOn)
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
			require.False(t, cfg.Mail.AllowLocalDebugHost)
			require.Equal(t, MaxMailCacheTTL, cfg.Mail.ResolveCacheTTL())
			require.Equal(t, DefaultMailTestRateLimitPerMinute, cfg.Mail.ResolveTestRateLimitPerMinute())
			require.Equal(t, "river_system", cfg.River.EffectiveSchema())
			require.Equal(t, int32(8), cfg.River.MaxConns)
			require.Equal(t, int32(1), cfg.River.MinConns)
			require.Equal(t, 4, cfg.River.EffectiveMaxWorkers())
			require.NotNil(t, cfg.OutboxCleanup.Enabled)
			require.True(t, cfg.OutboxCleanup.IsEnabled())
			require.Equal(t, 7*24*time.Hour, cfg.OutboxCleanup.Retention())
			require.NotNil(t, cfg.LogRetentionCleanup.Enabled, "环境模板必须显式声明 LogRetentionCleanup.Enabled=false")
			require.False(t, cfg.LogRetentionCleanup.IsEnabled(), "日志留存清理在所有环境模板（尤其是 prod）必须默认关闭")
			require.Equal(t, 30, cfg.LogRetentionCleanup.EffectiveAPILogRetentionDays())
			require.Equal(t, 30, cfg.LogRetentionCleanup.EffectiveMailDeliveryLogRetentionDays())
			require.Equal(t, 90, cfg.LogRetentionCleanup.EffectiveErrorLogRetentionDays())
			require.NotNil(t, cfg.LogRetentionCleanup.UsualLogRetentionDays, "环境模板必须显式声明 UsualLogRetentionDays")
			require.Equal(t, 30, cfg.LogRetentionCleanup.EffectiveUsualLogRetentionDays())
			require.NoError(t, cfg.Validate())
		})
	}

	t.Run("local_etc_system_yaml", func(t *testing.T) {
		var localCfg Config
		require.NoError(t, conf.Load(filepath.Join("..", "..", "etc", "system.yaml"), &localCfg))
		require.NoError(t, localCfg.Validate())
		require.Equal(t, "river_system", localCfg.River.EffectiveSchema())
		require.True(t, localCfg.OutboxCleanup.IsEnabled())
		require.NotNil(t, localCfg.LogRetentionCleanup.Enabled)
		require.False(t, localCfg.LogRetentionCleanup.IsEnabled())
		require.Equal(t, 30, localCfg.LogRetentionCleanup.EffectiveAPILogRetentionDays())
		require.Equal(t, 30, localCfg.LogRetentionCleanup.EffectiveMailDeliveryLogRetentionDays())
		require.Equal(t, 90, localCfg.LogRetentionCleanup.EffectiveErrorLogRetentionDays())
		require.Equal(t, 30, localCfg.LogRetentionCleanup.EffectiveUsualLogRetentionDays())
	})
}

func TestConfig_RiverAndLogRetentionCleanupDefaults(t *testing.T) {
	var zero Config
	require.Equal(t, "river_system", zero.River.EffectiveSchema())
	require.Equal(t, 4, zero.River.EffectiveMaxWorkers())
	require.Empty(t, zero.River.PGXPoolOptions())

	require.False(t, zero.LogRetentionCleanup.IsEnabled())
	require.False(t, zero.LogRetentionCleanup.UsesIntervalSchedule())
	require.Equal(t, DefaultLogRetentionCronSpec, zero.LogRetentionCleanup.EffectiveCronSpec())
	require.Equal(t, 24*time.Hour, zero.LogRetentionCleanup.Interval())
	require.Equal(t, 500, zero.LogRetentionCleanup.EffectiveBatchSize())
	require.Equal(t, 20, zero.LogRetentionCleanup.EffectiveMaxBatches())
	require.Equal(t, 30, zero.LogRetentionCleanup.EffectiveAPILogRetentionDays())
	require.Equal(t, 30, zero.LogRetentionCleanup.EffectiveMailDeliveryLogRetentionDays())
	require.Equal(t, 90, zero.LogRetentionCleanup.EffectiveErrorLogRetentionDays())
	require.Equal(t, 30, zero.LogRetentionCleanup.EffectiveUsualLogRetentionDays())
	require.NoError(t, zero.Validate())

	enabled := true
	zeroDays := 0
	negDays := -7
	customDays := 14
	customUsualDays := 21
	custom := Config{
		River: RiverConfig{
			Schema:     "river_system_custom",
			MaxConns:   6,
			MinConns:   2,
			MaxWorkers: 6,
		},
		LogRetentionCleanup: LogRetentionCleanupConfig{
			Enabled:                      &enabled,
			IntervalSeconds:              43200,
			BatchSize:                    99999, // 应被钳制为上限 5000
			MaxBatchesPerRun:             10,
			APILogRetentionDays:          &zeroDays,
			MailDeliveryLogRetentionDays: &negDays,
			ErrorLogRetentionDays:        &customDays,
			UsualLogRetentionDays:        &customUsualDays,
		},
	}
	require.Equal(t, "river_system_custom", custom.River.EffectiveSchema())
	require.Equal(t, 6, custom.River.EffectiveMaxWorkers())
	require.Len(t, custom.River.PGXPoolOptions(), 2)
	require.True(t, custom.LogRetentionCleanup.IsEnabled())
	require.True(t, custom.LogRetentionCleanup.UsesIntervalSchedule())
	require.Equal(t, 12*time.Hour, custom.LogRetentionCleanup.Interval())
	require.Equal(t, 5000, custom.LogRetentionCleanup.EffectiveBatchSize())
	require.Equal(t, 10, custom.LogRetentionCleanup.EffectiveMaxBatches())
	require.Equal(t, 0, custom.LogRetentionCleanup.EffectiveAPILogRetentionDays())
	require.Equal(t, 0, custom.LogRetentionCleanup.EffectiveMailDeliveryLogRetentionDays())
	require.Equal(t, 14, custom.LogRetentionCleanup.EffectiveErrorLogRetentionDays())
	require.Equal(t, 21, custom.LogRetentionCleanup.EffectiveUsualLogRetentionDays())
	require.Equal(t, 0, (LogRetentionCleanupConfig{UsualLogRetentionDays: &zeroDays}).EffectiveUsualLogRetentionDays())
	require.Equal(t, 0, (LogRetentionCleanupConfig{UsualLogRetentionDays: &negDays}).EffectiveUsualLogRetentionDays())
	require.NoError(t, custom.Validate())

	// 开启后配置非法 CronSpec 应被 Validate 拒绝
	badCron := Config{
		LogRetentionCleanup: LogRetentionCleanupConfig{
			Enabled:  &enabled,
			CronSpec: "invalid cron expr",
		},
	}
	require.Error(t, badCron.Validate())
}

func TestConfig_ValidateMailAllowLocalDebugHost(t *testing.T) {
	t.Run("allowed_in_dev_nacos_profile", func(t *testing.T) {
		t.Setenv(pkgconfig.EnvAppEnv, "")
		var cfg Config
		cfg.Nacos.Profile = pkgconfig.ProfileDev
		cfg.Mail.AllowLocalDebugHost = true
		require.NoError(t, cfg.Validate())
	})

	t.Run("allowed_in_dev_app_env", func(t *testing.T) {
		t.Setenv(pkgconfig.EnvAppEnv, "dev")
		var cfg Config
		cfg.Mail.AllowLocalDebugHost = true
		require.NoError(t, cfg.Validate())
	})

	t.Run("allowed_in_local_dev_mode", func(t *testing.T) {
		t.Setenv(pkgconfig.EnvAppEnv, "")
		var cfg Config
		cfg.Mode = "dev"
		cfg.Mail.AllowLocalDebugHost = true
		require.NoError(t, cfg.Validate())
	})

	t.Run("forbidden_in_prod_profile", func(t *testing.T) {
		t.Setenv(pkgconfig.EnvAppEnv, "")
		var cfg Config
		cfg.Nacos.Profile = pkgconfig.ProfileProd
		cfg.Mail.AllowLocalDebugHost = true
		require.Error(t, cfg.Validate())
	})

	t.Run("forbidden_in_test_profile", func(t *testing.T) {
		t.Setenv(pkgconfig.EnvAppEnv, "")
		var cfg Config
		cfg.Nacos.Profile = pkgconfig.ProfileTest
		cfg.Mail.AllowLocalDebugHost = true
		require.Error(t, cfg.Validate())
	})

	t.Run("forbidden_when_unspecified_fail_closed", func(t *testing.T) {
		t.Setenv(pkgconfig.EnvAppEnv, "")
		var cfg Config
		cfg.Mail.AllowLocalDebugHost = true
		require.Error(t, cfg.Validate())
	})

	t.Run("app_env_prod_overrides_dev_profile", func(t *testing.T) {
		t.Setenv(pkgconfig.EnvAppEnv, "prod")
		var cfg Config
		cfg.Nacos.Profile = pkgconfig.ProfileDev
		cfg.Mode = "dev"
		cfg.Mail.AllowLocalDebugHost = true
		require.Error(t, cfg.Validate())
	})
}

func TestConfig_ValidateMailKeyringMutualExclusion(t *testing.T) {
	var cfg Config
	cfg.Mail.KeyringFile = "/run/secrets/mail-keyring.yaml"
	cfg.Mail.Keyring = &MailKeyringConfig{
		Active: "v1",
		Keys:   map[string]string{"v1": "dGVzdA=="},
	}
	require.Error(t, cfg.Validate())

	cfg.Mail.Keyring = nil
	cfg.Mail.CacheTTL = -time.Second
	require.Error(t, cfg.Validate())

	cfg.Mail.CacheTTL = 0
	cfg.Mail.TestRateLimitPerMinute = -1
	require.Error(t, cfg.Validate())
}

func TestMailConfig_CacheTTLAndEnvFallback(t *testing.T) {
	require.Equal(t, 30*time.Second, (MailConfig{}).ResolveCacheTTL())
	require.Equal(t, 12*time.Second, (MailConfig{CacheTTL: 12 * time.Second}).ResolveCacheTTL())
	require.Equal(t, 30*time.Second, (MailConfig{CacheTTL: 2 * time.Minute}).ResolveCacheTTL())

	t.Setenv("SMTP_HOST", "smtp.example.com")
	t.Setenv("SMTP_PORT", "465")
	t.Setenv("SMTP_USERNAME", "noreply@example.com")
	t.Setenv("SMTP_PASSWORD", "env-secret-token")
	t.Setenv("SMTP_FROM", "noreply@example.com")
	t.Setenv("SMTP_FROM_NAME", "Blade Platform")

	cfg, ok := (MailConfig{}).ResolveEnvFallback()
	require.True(t, ok)
	require.Equal(t, pkgmail.ProviderSMTP, cfg.Provider)
	require.Equal(t, "smtp.example.com", cfg.Host)
	require.Equal(t, 465, cfg.Port)
	require.Equal(t, pkgmail.SecurityImplicitTLS, cfg.SecurityMode)
	require.Equal(t, "env-secret-token", cfg.Secret)
	require.Equal(t, "Blade Platform", cfg.FromName)

	// 端口 587 默认推导为 STARTTLS。
	t.Setenv("SMTP_PORT", "587")
	t.Setenv("SMTP_SECURITY_MODE", "")
	cfg587, ok := (MailConfig{}).ResolveEnvFallback()
	require.True(t, ok)
	require.Equal(t, pkgmail.SecuritySTARTTLS, cfg587.SecurityMode)

	// 缺少密码或发件地址非法时应判定不可用。
	t.Setenv("SMTP_FROM", "not-an-email")
	_, ok = (MailConfig{}).ResolveEnvFallback()
	require.False(t, ok)
}

// TestOutboxCleanupAndRiverConfig_DefaultsAndValidation 验证 system OutboxCleanup 默认开启、LogRetentionCleanup 默认关闭以及非法 River Schema 拦截。
func TestOutboxCleanupAndRiverConfig_DefaultsAndValidation(t *testing.T) {
	var def Config
	require.NoError(t, def.Validate())
	require.Equal(t, "river_system", def.River.EffectiveSchema())
	require.True(t, def.OutboxCleanup.IsEnabled())
	require.Equal(t, time.Hour, def.OutboxCleanup.Interval())
	require.Equal(t, 7*24*time.Hour, def.OutboxCleanup.Retention())
	require.Equal(t, 500, def.OutboxCleanup.EffectiveBatchSize())
	require.Equal(t, 20, def.OutboxCleanup.EffectiveMaxBatches())
	require.Equal(t, 10*time.Minute, def.OutboxCleanup.AlertPendingAge())
	require.False(t, def.LogRetentionCleanup.IsEnabled())

	disabled := false
	custom := Config{
		River: RiverConfig{Schema: "river_system_custom", MaxConns: 6, MinConns: 2, MaxWorkers: 6},
		OutboxCleanup: OutboxCleanupConfig{
			Enabled:                &disabled,
			IntervalSeconds:        900,
			RetentionDays:          14,
			BatchSize:              99999,
			MaxBatchesPerRun:       8,
			AlertPendingAgeSeconds: 180,
		},
	}
	require.NoError(t, custom.Validate())
	require.False(t, custom.OutboxCleanup.IsEnabled())
	require.Equal(t, 15*time.Minute, custom.OutboxCleanup.Interval())
	require.Equal(t, 14*24*time.Hour, custom.OutboxCleanup.Retention())
	require.Equal(t, 5000, custom.OutboxCleanup.EffectiveBatchSize())
	require.Equal(t, 8, custom.OutboxCleanup.EffectiveMaxBatches())
	require.Equal(t, 3*time.Minute, custom.OutboxCleanup.AlertPendingAge())
	mqCfg := custom.OutboxCleanup.ToMQConfig("system")
	require.False(t, mqCfg.IsEnabled())
	require.Equal(t, "system", mqCfg.EffectiveServiceName())

	badSchema := Config{River: RiverConfig{Schema: "public"}}
	require.Error(t, badSchema.Validate())
}
