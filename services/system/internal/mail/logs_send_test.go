package mail

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

type captureSendProvider struct {
	name    string
	lastCfg pkgmail.ChannelConfig
	lastMsg pkgmail.Message
	sendFn  func(ctx context.Context, cfg pkgmail.ChannelConfig, msg pkgmail.Message, opts pkgmail.DialOptions) (pkgmail.SendResult, error)
}

func (p *captureSendProvider) Name() string { return p.name }

func (p *captureSendProvider) Send(ctx context.Context, cfg pkgmail.ChannelConfig, msg pkgmail.Message, opts pkgmail.DialOptions) (pkgmail.SendResult, error) {
	p.lastCfg = cfg
	p.lastMsg = msg
	if p.sendFn != nil {
		return p.sendFn(ctx, cfg, msg, opts)
	}
	return pkgmail.SendResult{
		Provider:          cfg.Provider,
		ProviderMessageID: "msg-sent-ok-1",
		LatencyMs:         19,
	}, nil
}

func (p *captureSendProvider) Diagnose(ctx context.Context, cfg pkgmail.ChannelConfig, testMsg *pkgmail.Message, opts pkgmail.DialOptions) (pkgmail.SendResult, []pkgmail.DiagnosticStep, error) {
	return (&stubProvider{name: p.name}).Diagnose(ctx, cfg, testMsg, opts)
}

func TestSendMail_ZeroEphemeralLeakInheritanceAndLogsQuery(t *testing.T) {
	const (
		platHost   = "smtp.secret-platform-relay.example.com"
		platName   = "Platform-Private-SMTP"
		platSecret = "re_live_platform_send_secret"
		otpCode    = "918273"
	)

	prov := &captureSendProvider{name: pkgmail.ProviderSMTP}
	env := newMailTestEnv(t, func(opts *ServiceOptions) {
		opts.ProviderFactory = func(string) (pkgmail.Provider, error) { return prov, nil }
	})

	platCtx := actorCtx("000000", 1, "platform-admin")
	tenantCtx := actorCtx("100001", 2, "tenant-admin")

	// 1. 初始未配置时 GetRuntimeStatus 返回 available=false，SendMail 严格返回 48401。
	stInit, err := env.svc.GetRuntimeStatus(platCtx, "000000")
	require.NoError(t, err)
	require.False(t, stInit.GetAvailable())
	require.Empty(t, stInit.GetProvider())

	_, err = env.svc.SendMail(platCtx, &mailv1.SendMailRequest{
		TenantId:  "000000",
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		To:        "user@example.com",
		Variables: map[string]string{"code": otpCode, "expiresMinutes": "5"},
		Ephemeral: true,
	})
	assertBizCode(t, err, xerr.MailUnavailable)

	// 2. 平台 000000 配置品牌外观、自定义密码重置模板及活跃通道。
	_, err = env.svc.SaveBrandProfile(platCtx, "000000", &mailv1.SaveMailBrandProfileRequest{
		BrandName:       "Blade Platform",
		PrimaryColor:    "#2563EB",
		DefaultFromName: "Blade Auth",
		Revision:        0,
	})
	require.NoError(t, err)

	_, err = env.svc.SaveTemplate(platCtx, "000000", &mailv1.SaveMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthResetPasswordCode,
		Locale:    pkgmail.LocaleZHCN,
		Format:    pkgmail.FormatHTML,
		EditMode:  pkgmail.EditModeStructured,
		Subject:   "【{{brandName}}】平台重置密码 {{code}}",
		Structured: &mailv1.MailTemplateStructured{
			Heading:        "平台密码重置",
			Intro:          "请使用以下验证码完成密码重置：",
			HighlightLabel: "安全验证码",
			BodyNote:       "验证码 {{code}}，{{expiresMinutes}} 分钟内有效。",
			SecurityNotice: "如非本人操作请忽略。",
		},
		Revision: 0,
	})
	require.NoError(t, err)

	platCh, err := env.svc.SaveChannel(platCtx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         platName,
		Provider:     pkgmail.ProviderSMTP,
		Host:         platHost,
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "plat-user",
		Secret:       platSecret,
		FromAddress:  "no-reply@example.com",
	})
	require.NoError(t, err)
	_, err = env.svc.ActivateChannel(platCtx, "000000", snowflake.ID(platCh.GetId()), platCh.GetRevision())
	require.NoError(t, err)

	// 3. GetRuntimeStatus 立即返回就绪态（命中缓存更新），且非管理租户 100001 自动继承。
	stPlat, err := env.svc.GetRuntimeStatus(platCtx, "000000")
	require.NoError(t, err)
	require.True(t, stPlat.GetAvailable())
	require.Equal(t, pkgmail.SourceCustom, stPlat.GetEffectiveSource())
	require.Equal(t, pkgmail.ProviderSMTP, stPlat.GetProvider())

	stTenant, err := env.svc.GetRuntimeStatus(tenantCtx, "100001")
	require.NoError(t, err)
	require.True(t, stTenant.GetAvailable())
	require.Equal(t, pkgmail.SourceInheritPlatform, stTenant.GetEffectiveSource())
	require.Equal(t, pkgmail.ProviderSMTP, stTenant.GetProvider())

	// 4. 租户 100001 通过 INHERIT_PLATFORM 发送 auth.reset_password_code（即便主题模板包含 {{code}}，日志也严禁落库验证码明文！）。
	sendCtx := trace.WithTraceID(context.Background(), "trace-send-ephemeral-001")
	sendResp, err := env.svc.SendMail(sendCtx, &mailv1.SendMailRequest{
		TenantId:  "100001",
		SceneCode: pkgmail.SceneAuthResetPasswordCode,
		Locale:    pkgmail.LocaleZHCN,
		To:        "alice@example.com",
		Variables: map[string]string{"code": otpCode, "expiresMinutes": "5"},
		Ephemeral: false, // 验证即使调用方忘传 ephemeral=true，auth.*_code 场景仍强制按 ephemeral 保护
	})
	require.NoError(t, err)
	require.True(t, sendResp.GetAccepted())
	require.Equal(t, pkgmail.ProviderSMTP, sendResp.GetProvider())
	require.Equal(t, "msg-sent-ok-1", sendResp.GetProviderMessageId())
	require.NotZero(t, sendResp.GetDeliveryLogId())

	// 校验真实投递载荷应用了平台回退品牌色、发件人显示名、HTML+TEXT 双格式及正确验证码。
	require.Equal(t, "Blade Auth", prov.lastCfg.FromName)
	require.Equal(t, pkgmail.FormatHTML, prov.lastMsg.Format)
	require.Contains(t, prov.lastMsg.HTMLBody, "#2563EB")
	require.Contains(t, prov.lastMsg.HTMLBody, otpCode)
	require.Contains(t, prov.lastMsg.TextBody, otpCode)

	// 校验租户 100001 发送日志：零验证码明文、零平台通道 ID/名称泄露、收件人已脱敏。
	tLogs, err := env.svc.ListDeliveryLogs(tenantCtx, "100001", &mailv1.ListMailDeliveryLogsRequest{})
	require.NoError(t, err)
	require.Equal(t, int64(1), tLogs.GetTotal())
	require.Len(t, tLogs.GetRecords(), 1)
	rec0 := tLogs.GetRecords()[0]
	require.Equal(t, "a***e@example.com", rec0.GetRecipientMasked())
	require.Equal(t, pkgmail.SendStatusSent, rec0.GetSendStatus())
	require.Equal(t, "密码重置验证码通知", rec0.GetSubjectPreview())
	require.Zero(t, rec0.GetChannelId())
	require.NotContains(t, rec0.GetChannelName(), platName)
	require.Equal(t, "trace-send-ephemeral-001", rec0.GetTraceId())

	rawLogJSON, err := json.Marshal(rec0)
	require.NoError(t, err)
	require.NotContains(t, string(rawLogJSON), otpCode)
	require.NotContains(t, string(rawLogJSON), platSecret)
	require.NotContains(t, string(rawLogJSON), platHost)

	// 5. 租户 100001 覆盖自己的 TEXT 模板后优先使用本租户模板，且投递失败时日志脱敏擦除验证码、密码与平台主机。
	_, err = env.svc.SaveTemplate(tenantCtx, "100001", &mailv1.SaveMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleENUS,
		Format:     pkgmail.FormatTEXT,
		EditMode:   pkgmail.EditModeStructured,
		Subject:    "[Tenant100001] Code",
		CustomText: "Your code is {{code}}",
		Revision:   0,
	})
	require.NoError(t, err)

	env.now = env.now.Add(5 * time.Minute)
	prov.sendFn = func(_ context.Context, cfg pkgmail.ChannelConfig, msg pkgmail.Message, _ pkgmail.DialOptions) (pkgmail.SendResult, error) {
		require.Equal(t, pkgmail.FormatTEXT, msg.Format)
		require.Empty(t, msg.HTMLBody)
		require.Equal(t, "Your code is "+otpCode, msg.TextBody)
		return pkgmail.SendResult{Provider: cfg.Provider, LatencyMs: 31}, &pkgmail.DeliveryError{
			Stage:     pkgmail.ErrStageAuth,
			ErrorCode: "SMTP_535",
			Message:   "SMTP auth failed on " + platHost + " secret=" + cfg.Secret + " body=" + otpCode,
			BizCode:   xerr.MailDeliveryFailed,
		}
	}

	_, err = env.svc.SendMail(trace.WithTraceID(context.Background(), "trace-send-fail-002"), &mailv1.SendMailRequest{
		TenantId:  "100001",
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleENUS,
		To:        "bob@example.com",
		Variables: map[string]string{"code": otpCode},
		Ephemeral: true,
	})
	assertBizCode(t, err, xerr.MailDeliveryFailed)
	require.NotContains(t, err.Error(), platHost)
	require.NotContains(t, err.Error(), platSecret)
	require.NotContains(t, err.Error(), otpCode)

	// 6. 验证 ListDeliveryLogs 多维过滤（场景、状态、脱敏收件人关键字、时间范围、分页与跨租户隔离）。
	platLogs, err := env.svc.ListDeliveryLogs(platCtx, "000000", &mailv1.ListMailDeliveryLogsRequest{})
	require.NoError(t, err)
	require.Zero(t, platLogs.GetTotal()) // 000000 看不到 100001 的日志

	failedOnly, err := env.svc.ListDeliveryLogs(tenantCtx, "100001", &mailv1.ListMailDeliveryLogsRequest{
		SceneCode:        pkgmail.SceneAuthLoginCode,
		SendStatus:       pkgmail.SendStatusFailed,
		RecipientKeyword: "B***B@EXAMPLE",
		StartTime:        env.now.Add(-1 * time.Minute).Format("2006-01-02 15:04:05"),
		EndTime:          env.now.Add(1 * time.Minute).Format(time.RFC3339),
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), failedOnly.GetTotal())
	failRec := failedOnly.GetRecords()[0]
	require.Equal(t, "SMTP_535", failRec.GetErrorCode())
	require.Equal(t, pkgmail.ErrStageAuth, failRec.GetErrorStage())
	require.NotContains(t, failRec.GetErrorMessage(), platHost)
	require.NotContains(t, failRec.GetErrorMessage(), platSecret)
	require.NotContains(t, failRec.GetErrorMessage(), otpCode)

	// 分页查询（size=1, current=1 与 current=2 按 create_time DESC 排序）。
	page1, err := env.svc.ListDeliveryLogs(tenantCtx, "100001", &mailv1.ListMailDeliveryLogsRequest{Current: 1, Size: 1})
	require.NoError(t, err)
	require.Equal(t, int64(2), page1.GetTotal())
	require.Len(t, page1.GetRecords(), 1)
	require.Equal(t, pkgmail.SendStatusFailed, page1.GetRecords()[0].GetSendStatus())

	page2, err := env.svc.ListDeliveryLogs(tenantCtx, "100001", &mailv1.ListMailDeliveryLogsRequest{Current: 2, Size: 1})
	require.NoError(t, err)
	require.Len(t, page2.GetRecords(), 1)
	require.Equal(t, pkgmail.SendStatusSent, page2.GetRecords()[0].GetSendStatus())

	// 7. 租户切换至 CUSTOM 但未启用本租户通道 -> Fail-Closed 48401；缺少必选变量 code -> 400。
	_, err = env.svc.UpdateMailPolicy(tenantCtx, "100001", pkgmail.ChannelModeCustom, 0, pkgmail.LocaleZHCN)
	require.NoError(t, err)
	_, err = env.svc.SendMail(context.Background(), &mailv1.SendMailRequest{
		TenantId:  "100001",
		SceneCode: pkgmail.SceneAuthLoginCode,
		To:        "bob@example.com",
		Variables: map[string]string{"code": otpCode},
		Ephemeral: true,
	})
	assertBizCode(t, err, xerr.MailUnavailable)

	_, err = env.svc.SendMail(context.Background(), &mailv1.SendMailRequest{
		TenantId:  "000000",
		SceneCode: pkgmail.SceneAuthLoginCode,
		To:        "bob@example.com",
		Variables: map[string]string{"expiresMinutes": "5"},
		Ephemeral: true,
	})
	assertBizCode(t, err, xerr.RequestParamError)
}

func TestSendMail_EnvFallbackWithoutKeyring(t *testing.T) {
	t.Setenv("SMTP_HOST", "smtp.env-fallback.example.com")
	t.Setenv("SMTP_PORT", "587")
	t.Setenv("SMTP_USERNAME", "env-user")
	t.Setenv("SMTP_PASSWORD", "env-password-123")
	t.Setenv("SMTP_FROM", "env-noreply@example.com")

	prov := &captureSendProvider{name: pkgmail.ProviderSMTP}
	env := newMailTestEnv(t, func(opts *ServiceOptions) {
		opts.Keyring = nil
		opts.ProviderFactory = func(string) (pkgmail.Provider, error) { return prov, nil }
	})

	st, err := env.svc.GetRuntimeStatus(context.Background(), "000000")
	require.NoError(t, err)
	require.True(t, st.GetAvailable())
	require.Equal(t, pkgmail.SourceEnvFallback, st.GetEffectiveSource())

	resp, err := env.svc.SendMail(context.Background(), &mailv1.SendMailRequest{
		TenantId:  "000000",
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		To:        "fallback-user@example.com",
		Variables: map[string]string{"code": "556677", "expiresMinutes": "5"},
		Ephemeral: true,
	})
	require.NoError(t, err)
	require.True(t, resp.GetAccepted())
	require.Equal(t, "env-password-123", prov.lastCfg.Secret)
}
