package mail

import (
	"context"
	"testing"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

type stubProvider struct {
	name          string
	lastCfg       pkgmail.ChannelConfig
	lastMsg       *pkgmail.Message
	diagnoseCalls int
	diagnoseFn    func(ctx context.Context, cfg pkgmail.ChannelConfig, testMsg *pkgmail.Message, opts pkgmail.DialOptions) (pkgmail.SendResult, []pkgmail.DiagnosticStep, error)
}

func (p *stubProvider) Name() string { return p.name }

func (p *stubProvider) Send(_ context.Context, _ pkgmail.ChannelConfig, _ pkgmail.Message, _ pkgmail.DialOptions) (pkgmail.SendResult, error) {
	return pkgmail.SendResult{Provider: p.name, ProviderMessageID: "msg-send-1", LatencyMs: 12}, nil
}

func (p *stubProvider) Diagnose(ctx context.Context, cfg pkgmail.ChannelConfig, testMsg *pkgmail.Message, opts pkgmail.DialOptions) (pkgmail.SendResult, []pkgmail.DiagnosticStep, error) {
	p.diagnoseCalls++
	p.lastCfg = cfg
	p.lastMsg = testMsg
	if p.diagnoseFn != nil {
		return p.diagnoseFn(ctx, cfg, testMsg, opts)
	}
	steps := []pkgmail.DiagnosticStep{
		{Stage: pkgmail.StageNetworkTLS, Status: pkgmail.StepPassed, Message: "TCP 与 TLS 握手通过", LatencyMs: 5},
		{Stage: pkgmail.StageAuth, Status: pkgmail.StepPassed, Message: "邮局认证通过", LatencyMs: 6},
	}
	if testMsg == nil {
		steps = append(steps, pkgmail.DiagnosticStep{
			Stage:   pkgmail.StageTestDelivery,
			Status:  pkgmail.StepSkipped,
			Message: "未提供测试收件人，已跳过测试发信",
		})
		return pkgmail.SendResult{Provider: p.name, LatencyMs: 11}, steps, nil
	}
	steps = append(steps, pkgmail.DiagnosticStep{
		Stage:     pkgmail.StageTestDelivery,
		Status:    pkgmail.StepPassed,
		Message:   "测试邮件投递成功",
		LatencyMs: 9,
	})
	return pkgmail.SendResult{Provider: p.name, ProviderMessageID: "re_msg_diag_001", LatencyMs: 20}, steps, nil
}

func TestDiagnostic_FourStagesLogsAndRateLimit(t *testing.T) {
	stub := &stubProvider{name: pkgmail.ProviderSMTP}
	env := newMailTestEnv(t, func(opts *ServiceOptions) {
		opts.ProviderFactory = func(string) (pkgmail.Provider, error) { return stub, nil }
	})

	ctx := trace.WithTraceID(actorCtx("000000", 88, "ops-admin"), "trace-mail-diag-001")
	ch, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "Prod SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "re_live_diag_secret",
		FromAddress:  "noreply@example.com",
	})
	require.NoError(t, err)
	ch, err = env.svc.ActivateChannel(ctx, "000000", snowflake.ID(ch.GetId()), ch.GetRevision())
	require.NoError(t, err)
	initialRev := ch.GetRevision()

	var beforeRow ChannelModel
	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).Where("id = ?", snowflake.ID(ch.GetId())).Take(&beforeRow).Error)

	// 推进时钟并切换另一名仅执行诊断的操作人，验证诊断快照更新不会篡改配置 revision、update_user 与 update_time。
	env.now = env.now.Add(1 * time.Hour)
	diagActorCtx := trace.WithTraceID(actorCtx("000000", 999, "diag-operator"), "trace-mail-diag-001")

	// 1. 仅做连接与认证诊断（test_recipient 为空）：4 段有序输出，TEST_DELIVERY=SKIPPED，不写投递日志、不递增 revision、不消耗试发配额。
	connResp, err := env.svc.DiagnoseChannel(diagActorCtx, "000000", &mailv1.DiagnoseMailChannelRequest{
		ChannelId: ch.GetId(),
	})
	require.NoError(t, err)
	require.True(t, connResp.GetOk())
	require.Empty(t, connResp.GetFailedStage())
	require.Len(t, connResp.GetSteps(), 4)
	require.Equal(t, []string{
		pkgmail.StageCredential,
		pkgmail.StageNetworkTLS,
		pkgmail.StageAuth,
		pkgmail.StageTestDelivery,
	}, []string{
		connResp.GetSteps()[0].GetStage(),
		connResp.GetSteps()[1].GetStage(),
		connResp.GetSteps()[2].GetStage(),
		connResp.GetSteps()[3].GetStage(),
	})
	require.Equal(t, pkgmail.StepPassed, connResp.GetSteps()[0].GetStatus())
	require.Equal(t, pkgmail.StepPassed, connResp.GetSteps()[1].GetStatus())
	require.Equal(t, pkgmail.StepPassed, connResp.GetSteps()[2].GetStatus())
	require.Equal(t, pkgmail.StepSkipped, connResp.GetSteps()[3].GetStatus())
	require.Nil(t, stub.lastMsg)
	require.Equal(t, "re_live_diag_secret", stub.lastCfg.Secret)

	// 检查 last_test_* 已更新且配置 revision、update_user 与 update_time 均保持不变。
	var chRow ChannelModel
	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).Where("id = ?", snowflake.ID(ch.GetId())).Take(&chRow).Error)
	require.NotNil(t, chRow.LastTestedAt)
	require.True(t, chRow.LastTestedAt.Equal(env.now))
	require.NotNil(t, chRow.LastTestOK)
	require.True(t, *chRow.LastTestOK)
	require.Equal(t, initialRev, chRow.Revision)
	require.Equal(t, beforeRow.UpdateUser, chRow.UpdateUser)
	require.True(t, beforeRow.UpdateTime.Equal(chRow.UpdateTime))

	var logCount int64
	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).Model(&DeliveryLogModel{}).Count(&logCount).Error)
	require.Zero(t, logCount)

	// 2. 带测试收件人执行全四段诊断与真实试发（第 1 次）。
	sendResp, err := env.svc.DiagnoseChannel(ctx, "000000", &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     ch.GetId(),
		TestRecipient: "alice@example.com",
		Locale:        pkgmail.LocaleZHCN,
	})
	require.NoError(t, err)
	require.True(t, sendResp.GetOk())
	require.Equal(t, "re_msg_diag_001", sendResp.GetProviderMessageId())
	require.Equal(t, pkgmail.StepPassed, sendResp.GetSteps()[3].GetStatus())
	require.NotNil(t, stub.lastMsg)
	require.Equal(t, "alice@example.com", stub.lastMsg.To)
	require.Equal(t, pkgmail.FormatHTML, stub.lastMsg.Format)

	var logs []DeliveryLogModel
	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).Order("id ASC").Find(&logs).Error)
	require.Len(t, logs, 1)
	require.Equal(t, "a***e@example.com", logs[0].RecipientMasked)
	require.Equal(t, pkgmail.SendStatusSent, logs[0].SendStatus)
	require.Equal(t, pkgmail.SceneSystemTestMail, logs[0].SceneCode)
	require.Equal(t, "re_msg_diag_001", logs[0].ProviderMessageID)
	require.Equal(t, "trace-mail-diag-001", logs[0].TraceID)

	// 3. 使用验证码场景试发时，日志 subject_preview 绝不包含示例验证码明文（第 2 次）。
	_, err = env.svc.DiagnoseChannel(ctx, "000000", &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     ch.GetId(),
		TestRecipient: "bob@example.com",
		Locale:        pkgmail.LocaleZHCN,
		SceneCode:     pkgmail.SceneAuthLoginCode,
	})
	require.NoError(t, err)
	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).Order("id ASC").Find(&logs).Error)
	require.Len(t, logs, 2)
	require.NotContains(t, logs[1].SubjectPreview, "482916")
	require.Equal(t, "登录验证码通知", logs[1].SubjectPreview)

	// 4. 上游 AUTH 阶段失败时返回结构化诊断结果、刷新 last_test_ok=false 并落盘脱敏 FAILED 日志（第 3 次）。
	stub.diagnoseFn = func(_ context.Context, _ pkgmail.ChannelConfig, _ *pkgmail.Message, _ pkgmail.DialOptions) (pkgmail.SendResult, []pkgmail.DiagnosticStep, error) {
		de := &pkgmail.DeliveryError{
			Stage:     pkgmail.ErrStageAuth,
			ErrorCode: "SMTP_535",
			Message:   "SMTP 账号或授权码认证失败",
			BizCode:   xerr.MailDeliveryFailed,
		}
		return pkgmail.SendResult{Provider: pkgmail.ProviderSMTP, LatencyMs: 18}, []pkgmail.DiagnosticStep{
			{Stage: pkgmail.StageNetworkTLS, Status: pkgmail.StepPassed, Message: "TLS ok", LatencyMs: 6},
			{Stage: pkgmail.StageAuth, Status: pkgmail.StepFailed, ErrorCode: "SMTP_535", Message: de.Message, Suggestion: "检查授权码", LatencyMs: 12},
			{Stage: pkgmail.StageTestDelivery, Status: pkgmail.StepSkipped, Message: "认证失败，已跳过"},
		}, de
	}
	failResp, err := env.svc.DiagnoseChannel(ctx, "000000", &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     ch.GetId(),
		TestRecipient: "carol@example.com",
	})
	require.NoError(t, err)
	require.False(t, failResp.GetOk())
	require.Equal(t, pkgmail.StageAuth, failResp.GetFailedStage())
	require.Equal(t, pkgmail.StepFailed, failResp.GetSteps()[2].GetStatus())
	require.Equal(t, pkgmail.StepSkipped, failResp.GetSteps()[3].GetStatus())

	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).Where("id = ?", snowflake.ID(ch.GetId())).Take(&chRow).Error)
	require.NotNil(t, chRow.LastTestOK)
	require.False(t, *chRow.LastTestOK)

	require.NoError(t, env.db.WithContext(mailDBCtx(ctx, "000000")).Order("id ASC").Find(&logs).Error)
	require.Len(t, logs, 3)
	require.Equal(t, pkgmail.SendStatusFailed, logs[2].SendStatus)
	require.Equal(t, "SMTP_535", logs[2].ErrorCode)
	require.NotContains(t, logs[2].ErrorMessage, "re_live_diag_secret")

	// 5. 同租户第 4 次测试发信触发每分钟频控上限（48412）。
	_, err = env.svc.DiagnoseChannel(ctx, "000000", &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     ch.GetId(),
		TestRecipient: "dave@example.com",
	})
	assertBizCode(t, err, xerr.MailTestRateLimited)

	// 6. 非管理租户禁止按 channel_id 诊断 000000 的通道（48402），但可通过 channel_id=0 诊断自身继承的生效路径且不暴露平台通道 ID。
	stub.diagnoseFn = nil
	tenantCtx := actorCtx("100001", 99, "tenant-ops")
	_, err = env.svc.DiagnoseChannel(tenantCtx, "100001", &mailv1.DiagnoseMailChannelRequest{
		ChannelId: ch.GetId(),
	})
	assertBizCode(t, err, xerr.MailChannelNotFound)

	inheritedResp, err := env.svc.DiagnoseChannel(tenantCtx, "100001", &mailv1.DiagnoseMailChannelRequest{
		TestRecipient: "tenant-user@example.com",
	})
	require.NoError(t, err)
	require.True(t, inheritedResp.GetOk())
	require.Zero(t, inheritedResp.GetChannelId())
}

func TestDiagnostic_KeyringFailureAndMemoryRateLimitFallback(t *testing.T) {
	// 先使用有效密钥环创建通道，再构造无 Redis 且更换密钥环（模拟密钥缺失）的服务实例验证 CREDENTIAL 阶段失败与内存限流回退。
	env := newMailTestEnv(t)
	ctx := actorCtx("000000", 1, "admin")
	ch, err := env.svc.SaveChannel(ctx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         "Keyring Broken SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "re_secret_abc",
		FromAddress:  "noreply@example.com",
	})
	require.NoError(t, err)

	now := time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC)
	degradedSvc := NewService(ServiceOptions{
		DB:      env.db,
		Redis:   nil, // 验证无 Redis 时进程内限流回退
		Keyring: nil, // 模拟密钥环未就绪
		Config:  env.svc.cfg,
		Now:     func() time.Time { return now },
	})

	for i := 0; i < 3; i++ {
		resp, diagErr := degradedSvc.DiagnoseChannel(ctx, "000000", &mailv1.DiagnoseMailChannelRequest{
			ChannelId:     ch.GetId(),
			TestRecipient: "check@example.com",
		})
		require.NoError(t, diagErr)
		require.False(t, resp.GetOk())
		require.Equal(t, pkgmail.StageCredential, resp.GetFailedStage())
		require.Len(t, resp.GetSteps(), 4)
		require.Equal(t, pkgmail.StepFailed, resp.GetSteps()[0].GetStatus())
		require.Equal(t, pkgmail.StepSkipped, resp.GetSteps()[1].GetStatus())
		require.Equal(t, pkgmail.StepSkipped, resp.GetSteps()[2].GetStatus())
		require.Equal(t, pkgmail.StepSkipped, resp.GetSteps()[3].GetStatus())
	}

	// 第 4 次触发进程内每分钟频控（48412）。
	_, err = degradedSvc.DiagnoseChannel(ctx, "000000", &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     ch.GetId(),
		TestRecipient: "check@example.com",
	})
	assertBizCode(t, err, xerr.MailTestRateLimited)

	// 推进时间超过 1 分钟窗口后应自动放行。
	now = now.Add(61 * time.Second)
	respAfterWindow, err := degradedSvc.DiagnoseChannel(ctx, "000000", &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     ch.GetId(),
		TestRecipient: "check@example.com",
	})
	require.NoError(t, err)
	require.Equal(t, pkgmail.StageCredential, respAfterWindow.GetFailedStage())
}

func TestDiagnostic_EnvFallbackChannel(t *testing.T) {
	t.Setenv("SMTP_HOST", "smtp.env.example.com")
	t.Setenv("SMTP_PORT", "465")
	t.Setenv("SMTP_USERNAME", "env-user")
	t.Setenv("SMTP_PASSWORD", "env-secret-pw")
	t.Setenv("SMTP_FROM", "env@example.com")

	stub := &stubProvider{name: pkgmail.ProviderSMTP}
	env := newMailTestEnv(t, func(opts *ServiceOptions) {
		opts.Keyring = nil
		opts.ProviderFactory = func(string) (pkgmail.Provider, error) { return stub, nil }
	})

	platCtx := actorCtx("000000", 1, "platform-admin")
	resp, err := env.svc.DiagnoseChannel(platCtx, "000000", &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     0,
		TestRecipient: "ops@example.com",
	})
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Zero(t, resp.GetChannelId())
	require.Equal(t, "ENV_FALLBACK", resp.GetChannelName())
	require.Equal(t, pkgmail.ProviderSMTP, resp.GetProvider())
	require.Equal(t, "env-secret-pw", stub.lastCfg.Secret)
	require.Equal(t, pkgmail.SecurityImplicitTLS, stub.lastCfg.SecurityMode)
}

func TestDiagnostic_InheritedPlatformRedactsHostAndConfigDetails(t *testing.T) {
	const (
		platHost     = "https://api.secret-platform-mail.example.com"
		platHostname = "api.secret-platform-mail.example.com"
		platChName   = "Platform-Secret-Relay"
		platFrom     = "platform-ops@secret-corp.example.com"
		platUser     = "plat-internal-user"
		platSecret   = "re_live_platform_super_secret_987"
	)

	stub := &stubProvider{
		name: pkgmail.ProviderResendAPI,
		diagnoseFn: func(_ context.Context, cfg pkgmail.ChannelConfig, _ *pkgmail.Message, _ pkgmail.DialOptions) (pkgmail.SendResult, []pkgmail.DiagnosticStep, error) {
			de := &pkgmail.DeliveryError{
				Stage:     pkgmail.ErrStageAuth,
				ErrorCode: "HTTP_403",
				Message:   "Rejected by " + platHost + " for user " + platUser + " from " + platFrom + " (" + platChName + ") key=" + cfg.Secret,
				BizCode:   xerr.MailDeliveryFailed,
			}
			return pkgmail.SendResult{Provider: pkgmail.ProviderResendAPI, LatencyMs: 15}, []pkgmail.DiagnosticStep{
				{
					Stage:     pkgmail.StageNetworkTLS,
					Status:    pkgmail.StepPassed,
					Message:   "已通过 HTTPS (TLS 1.2+) 连通 " + platHostname,
					LatencyMs: 7,
				},
				{
					Stage:      pkgmail.StageAuth,
					Status:     pkgmail.StepFailed,
					ErrorCode:  "HTTP_403",
					Message:    de.Message,
					Suggestion: "请检查 " + platHost + " 上的账号 " + platUser + " 与发件人 " + platFrom,
					LatencyMs:  8,
				},
				{
					Stage:   pkgmail.StageTestDelivery,
					Status:  pkgmail.StepSkipped,
					Message: "认证失败，已跳过",
				},
			}, de
		},
	}

	env := newMailTestEnv(t, func(opts *ServiceOptions) {
		opts.ProviderFactory = func(string) (pkgmail.Provider, error) { return stub, nil }
	})

	platCtx := actorCtx("000000", 1, "platform-admin")
	platCh, err := env.svc.SaveChannel(platCtx, "000000", &mailv1.SaveMailChannelRequest{
		Name:         platChName,
		Provider:     pkgmail.ProviderResendAPI,
		Host:         platHost,
		Port:         443,
		SecurityMode: pkgmail.SecurityHTTPS,
		Username:     platUser,
		Secret:       platSecret,
		FromAddress:  platFrom,
	})
	require.NoError(t, err)
	_, err = env.svc.ActivateChannel(platCtx, "000000", snowflake.ID(platCh.GetId()), platCh.GetRevision())
	require.NoError(t, err)

	tenantCtx := actorCtx("100001", 2, "tenant-admin")
	resp, err := env.svc.DiagnoseChannel(tenantCtx, "100001", &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     0,
		TestRecipient: "verify@example.com",
		Locale:        pkgmail.LocaleZHCN,
	})
	require.NoError(t, err)
	require.False(t, resp.GetOk())
	require.Zero(t, resp.GetChannelId())

	forbidden := []string{platHost, platHostname, platChName, platFrom, platUser, platSecret}
	for _, secretItem := range forbidden {
		require.NotContains(t, resp.GetChannelName(), secretItem)
		require.NotContains(t, resp.GetSummary(), secretItem)
		for _, st := range resp.GetSteps() {
			require.NotContains(t, st.GetMessage(), secretItem)
			require.NotContains(t, st.GetSuggestion(), secretItem)
		}
	}

	var logs []DeliveryLogModel
	require.NoError(t, env.db.WithContext(mailDBCtx(tenantCtx, "100001")).Find(&logs).Error)
	require.Len(t, logs, 1)
	for _, secretItem := range forbidden {
		require.NotContains(t, logs[0].ChannelName, secretItem)
		require.NotContains(t, logs[0].ErrorMessage, secretItem)
	}
}
