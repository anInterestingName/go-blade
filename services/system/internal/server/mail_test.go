package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	pkgmail "github.com/go-blade/pkg/mail"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	sysmail "github.com/go-blade/services/system/internal/mail"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type mailServerTestProvider struct{}

func (p *mailServerTestProvider) Name() string { return pkgmail.ProviderSMTP }

func (p *mailServerTestProvider) Send(_ context.Context, cfg pkgmail.ChannelConfig, _ pkgmail.Message, _ pkgmail.DialOptions) (pkgmail.SendResult, error) {
	return pkgmail.SendResult{Provider: cfg.Provider, ProviderMessageID: "srv-msg-1", LatencyMs: 14}, nil
}

func (p *mailServerTestProvider) Diagnose(_ context.Context, cfg pkgmail.ChannelConfig, testMsg *pkgmail.Message, _ pkgmail.DialOptions) (pkgmail.SendResult, []pkgmail.DiagnosticStep, error) {
	steps := []pkgmail.DiagnosticStep{
		{Stage: pkgmail.StageNetworkTLS, Status: pkgmail.StepPassed, Message: "TLS OK", LatencyMs: 4},
		{Stage: pkgmail.StageAuth, Status: pkgmail.StepPassed, Message: "AUTH OK", LatencyMs: 5},
	}
	if testMsg == nil {
		steps = append(steps, pkgmail.DiagnosticStep{Stage: pkgmail.StageTestDelivery, Status: pkgmail.StepSkipped, Message: "SKIPPED"})
		return pkgmail.SendResult{Provider: cfg.Provider, LatencyMs: 9}, steps, nil
	}
	steps = append(steps, pkgmail.DiagnosticStep{Stage: pkgmail.StageTestDelivery, Status: pkgmail.StepPassed, Message: "SENT", LatencyMs: 8})
	return pkgmail.SendResult{Provider: cfg.Provider, ProviderMessageID: "srv-diag-1", LatencyMs: 17}, steps, nil
}

func setupMailServerTest(t *testing.T) (*MailServer, *rpctest.TestMachineIssuer, grpc.UnaryServerInterceptor) {
	t.Helper()
	_ = snowflake.InitSnowflake(1)

	dsn := fmt.Sprintf("file:%s_%d?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"), time.Now().UnixNano())
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.AutoMigrate(sysmail.AutoMigrateModels()...))

	mr := miniredis.RunT(t)
	rds, err := zeroredis.NewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	keyB64 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x42}, 32))
	kr, err := sysmail.NewKeyring("v1", map[string]string{"v1": keyB64})
	require.NoError(t, err)

	mailSvc := sysmail.NewService(sysmail.ServiceOptions{
		DB:      db,
		Redis:   rds,
		Keyring: kr,
		Config:  config.MailConfig{CacheTTL: 30 * time.Second, TestRateLimitPerMinute: 3},
		DialOptions: &pkgmail.DialOptions{
			Lookup: func(context.Context, string) ([]netip.Addr, error) {
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			},
		},
		ProviderFactory: func(string) (pkgmail.Provider, error) { return &mailServerTestProvider{}, nil },
	})

	svcCtx := &svc.ServiceContext{
		DB:          db,
		Redis:       rds,
		MailKeyring: kr,
		MailService: mailSvc,
	}
	srv := NewMailServer(svcCtx)

	reg, err := contract.Load(mailv1.File_api_proto_mail_v1_mail_proto)
	require.NoError(t, err)
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)

	testRules := rpctest.TestMachineRulesFromContract(rules)
	// 追加放宽策略以便测试 MailServer handler 自身的纵深防御（放行 auth/desk 调用 SendMail、仅放行 auth 调用 GetRuntimeStatus、拒绝其他调用方与携带用户身份）。
	testRules = append(testRules, rpctest.TestMachineRule{
		Target:   "system",
		Methods:  []string{mailv1.MailService_SendMail_FullMethodName, mailv1.MailService_GetRuntimeStatus_FullMethodName},
		Scope:    "blade.rpc.system.mail-dispatch",
		Callers:  []string{"gateway", "desk"},
		Identity: "either",
	})

	issuer := rpctest.NewTestMachineIssuer(t, "auth", "desk", "gateway", "system")
	srvInt := issuer.ServerInterceptor(t, "system", testRules)
	return srv, issuer, srvInt
}

func TestMailServer_AllManagementAndMachineRPCs(t *testing.T) {
	srv, issuer, srvInt := setupMailServerTest(t)

	adminCtx := i18n.WithLocale(
		jwt.WithClaims(tenant.WithTenant(t.Context(), "000000"), &jwt.BladeClaims{
			TenantID: "000000", UserID: 100, DeptID: 10, Account: "admin", UserName: "系统管理员",
		}),
		i18n.LocaleZH,
	)

	// 1. Overview & Policy
	ov, err := srv.GetMailOverview(adminCtx, &mailv1.GetMailOverviewRequest{})
	require.NoError(t, err)
	require.False(t, ov.GetReady())
	require.True(t, ov.GetKeyringReady())

	// 2. Save / List / Activate / Diagnose / Deactivate / Delete Channel
	ch, err := srv.SaveMailChannel(adminCtx, &mailv1.SaveMailChannelRequest{
		Name:         "Primary SMTP",
		Provider:     pkgmail.ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: pkgmail.SecuritySTARTTLS,
		Username:     "resend",
		Secret:       "re_live_srv_secret",
		FromAddress:  "noreply@example.com",
	})
	require.NoError(t, err)
	require.True(t, ch.GetCredentialConfigured())

	chList, err := srv.ListMailChannels(adminCtx, &mailv1.ListMailChannelsRequest{})
	require.NoError(t, err)
	require.Len(t, chList.GetRecords(), 1)

	ch, err = srv.ActivateMailChannel(adminCtx, &mailv1.MailChannelActionRequest{Id: ch.GetId(), Revision: ch.GetRevision()})
	require.NoError(t, err)
	require.True(t, ch.GetIsActive())

	diagResp, err := srv.DiagnoseMailChannel(adminCtx, &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     ch.GetId(),
		TestRecipient: "ops@example.com",
	})
	require.NoError(t, err)
	require.True(t, diagResp.GetOk())
	require.Len(t, diagResp.GetSteps(), 4)

	// 3. Brand Profile CRUD + 48410 gRPC BizError 往返验证
	brand, err := srv.GetMailBrandProfile(adminCtx, &mailv1.GetMailBrandProfileRequest{})
	require.NoError(t, err)
	require.False(t, brand.GetIsCustomized())

	brand, err = srv.SaveMailBrandProfile(adminCtx, &mailv1.SaveMailBrandProfileRequest{
		BrandName:    "Server Brand",
		PrimaryColor: "#1677FF",
		Revision:     0,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), brand.GetRevision())

	_, err = srv.SaveMailBrandProfile(adminCtx, &mailv1.SaveMailBrandProfileRequest{
		BrandName:    "Stale Brand",
		PrimaryColor: "#1677FF",
		Revision:     0,
	})
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok)
	require.Equal(t, codes.Aborted, st.Code())
	bizCode, _, parsed := xerr.ParseGrpcBizError(st.Message())
	require.True(t, parsed)
	require.Equal(t, xerr.MailTemplateConflict, bizCode)

	// 4. Templates List / Save / Preview / Reset
	tplList, err := srv.ListMailTemplates(adminCtx, &mailv1.ListMailTemplatesRequest{})
	require.NoError(t, err)
	require.Len(t, tplList.GetRecords(), 14)

	tplSaved, err := srv.SaveMailTemplate(adminCtx, &mailv1.SaveMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleZHCN,
		Format:     pkgmail.FormatTEXT,
		EditMode:   pkgmail.EditModeStructured,
		Subject:    "【{{brandName}}】验证码",
		CustomText: "验证码 {{code}}",
		Revision:   0,
	})
	require.NoError(t, err)
	require.True(t, tplSaved.GetIsCustomized())

	prevResp, err := srv.PreviewMailTemplate(adminCtx, &mailv1.PreviewMailTemplateRequest{
		SceneCode:  pkgmail.SceneAuthLoginCode,
		Locale:     pkgmail.LocaleZHCN,
		Format:     pkgmail.FormatTEXT,
		EditMode:   pkgmail.EditModeStructured,
		Subject:    "【{{brandName}}】草稿",
		CustomText: "草稿 {{code}}",
	})
	require.NoError(t, err)
	require.Contains(t, prevResp.GetTextBody(), "482916")

	resetResp, err := srv.ResetMailTemplate(adminCtx, &mailv1.ResetMailTemplateRequest{
		SceneCode: pkgmail.SceneAuthLoginCode,
		Locale:    pkgmail.LocaleZHCN,
		Revision:  tplSaved.GetRevision(),
	})
	require.NoError(t, err)
	require.False(t, resetResp.GetIsCustomized())

	// 5. Machine RPCs (GetRuntimeStatus & SendMail) 纵深防御与正常执行
	invokeMachine := func(service, scopeTenant string, withUser bool, fullMethod string, fn func(context.Context) (any, error)) (any, error) {
		tok := issuer.SignToken(t, service, "service-system", jwt.RPCMachineScope, "blade.rpc.system.mail-dispatch", jwt.RPCTenantScope(scopeTenant))
		md := metadata.Pairs("authorization", "Bearer "+tok, pkgrpc.MetadataTenantID, scopeTenant)
		inCtx := tenant.WithTenant(t.Context(), scopeTenant)
		if withUser {
			md.Set(pkgrpc.MetadataUserID, "100")
			inCtx = jwt.WithClaims(inCtx, &jwt.BladeClaims{TenantID: scopeTenant, UserID: 100})
		}
		inCtx = metadata.NewIncomingContext(inCtx, md)
		return srvInt(inCtx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(authCtx context.Context, _ any) (any, error) {
			return fn(authCtx)
		})
	}

	// auth 纯机器调用成功
	rawStatus, err := invokeMachine("auth", "000000", false, mailv1.MailService_GetRuntimeStatus_FullMethodName, func(authCtx context.Context) (any, error) {
		return srv.GetRuntimeStatus(authCtx, &mailv1.GetRuntimeStatusRequest{TenantId: "000000"})
	})
	require.NoError(t, err)
	require.True(t, rawStatus.(*mailv1.GetRuntimeStatusResponse).GetAvailable())

	rawSend, err := invokeMachine("auth", "000000", false, mailv1.MailService_SendMail_FullMethodName, func(authCtx context.Context) (any, error) {
		return srv.SendMail(authCtx, &mailv1.SendMailRequest{
			TenantId:  "000000",
			SceneCode: pkgmail.SceneAuthLoginCode,
			To:        "member@example.com",
			Variables: map[string]string{"code": "778899", "expiresMinutes": "5"},
			Ephemeral: true,
		})
	})
	require.NoError(t, err)
	require.True(t, rawSend.(*mailv1.SendMailResponse).GetAccepted())

	// desk 机器调用允许 SendMail（统一通知中台），但仍禁止探测 GetRuntimeStatus
	deskSend, err := invokeMachine("desk", "000000", false, mailv1.MailService_SendMail_FullMethodName, func(authCtx context.Context) (any, error) {
		return srv.SendMail(authCtx, &mailv1.SendMailRequest{
			TenantId:  "000000",
			SceneCode: pkgmail.SceneNotificationAlert,
			To:        "ops@example.com",
			Variables: map[string]string{
				"title":   "待审核退款提醒",
				"summary": "有一条新的退款申请",
			},
		})
	})
	require.NoError(t, err)
	require.True(t, deskSend.(*mailv1.SendMailResponse).GetAccepted())

	_, err = invokeMachine("desk", "000000", false, mailv1.MailService_GetRuntimeStatus_FullMethodName, func(authCtx context.Context) (any, error) {
		return srv.GetRuntimeStatus(authCtx, &mailv1.GetRuntimeStatusRequest{TenantId: "000000"})
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 非 auth/desk 调用方被 handler 纵深拦截 (PermissionDenied)
	_, err = invokeMachine("gateway", "000000", false, mailv1.MailService_SendMail_FullMethodName, func(authCtx context.Context) (any, error) {
		return srv.SendMail(authCtx, &mailv1.SendMailRequest{
			TenantId:  "000000",
			SceneCode: pkgmail.SceneAuthLoginCode,
			To:        "member@example.com",
			Variables: map[string]string{"code": "778899"},
			Ephemeral: true,
		})
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 携带用户身份被拒绝 (PermissionDenied)
	_, err = invokeMachine("gateway", "000000", true, mailv1.MailService_GetRuntimeStatus_FullMethodName, func(authCtx context.Context) (any, error) {
		return srv.GetRuntimeStatus(authCtx, &mailv1.GetRuntimeStatusRequest{TenantId: "000000"})
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 请求租户与上下文租户不一致被拒绝 (PermissionDenied)
	_, err = invokeMachine("auth", "000000", false, mailv1.MailService_GetRuntimeStatus_FullMethodName, func(authCtx context.Context) (any, error) {
		return srv.GetRuntimeStatus(authCtx, &mailv1.GetRuntimeStatusRequest{TenantId: "100001"})
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 未认证直接调用被拒绝 (Unauthenticated)
	_, err = srv.GetRuntimeStatus(tenant.WithTenant(t.Context(), "000000"), &mailv1.GetRuntimeStatusRequest{TenantId: "000000"})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 6. ListMailDeliveryLogs 查询诊断试发 + 内部 SendMail 产出的脱敏记录（且零验证码明文）
	logsResp, err := srv.ListMailDeliveryLogs(adminCtx, &mailv1.ListMailDeliveryLogsRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Equal(t, int64(3), logsResp.GetTotal())
	for _, item := range logsResp.GetRecords() {
		require.NotContains(t, item.GetSubjectPreview(), "778899")
	}

	// 7. 停用通道 + 更新策略 + 删除通道
	polOv, err := srv.UpdateMailPolicy(adminCtx, &mailv1.UpdateMailPolicyRequest{ChannelMode: pkgmail.ChannelModeDisabled, Revision: brand.GetRevision()})
	require.NoError(t, err)
	require.False(t, polOv.GetReady())

	ch, err = srv.DeactivateMailChannel(adminCtx, &mailv1.MailChannelActionRequest{Id: ch.GetId(), Revision: ch.GetRevision()})
	require.NoError(t, err)
	delResp, err := srv.DeleteMailChannel(adminCtx, &mailv1.DeleteMailChannelRequest{Id: ch.GetId(), Revision: ch.GetRevision()})
	require.NoError(t, err)
	require.True(t, delResp.GetDeleted())
}
