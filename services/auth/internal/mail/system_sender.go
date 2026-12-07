package mail

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	pkgmail "github.com/go-blade/pkg/mail"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	defaultCodeExpiresMinutes = "5"
	runtimeStatusTimeout      = 2 * time.Second
)

// SystemSender 通过 System 托管的 mail.v1.MailService 动态投递认证验证码邮件。
// 验证码仅驻留内存并以 MACHINE 身份与 ephemeral=true 直发，不持久化明文也不转发用户态凭证。
type SystemSender struct {
	client mailv1.MailServiceClient
}

// NewSystemSender 构造基于 mail.v1.MailServiceClient 的动态发信适配器。
func NewSystemSender(client mailv1.MailServiceClient) *SystemSender {
	return &SystemSender{client: client}
}

// SceneCodeForPurpose 将认证邮件用途精准映射为 pkg/mail 冻结的业务场景编码。
func SceneCodeForPurpose(purpose string) (string, error) {
	switch strings.TrimSpace(purpose) {
	case PurposeVerification, PurposeLogin, pkgmail.SceneAuthLoginCode:
		return pkgmail.SceneAuthLoginCode, nil
	case PurposeRegister, pkgmail.SceneAuthRegisterCode:
		return pkgmail.SceneAuthRegisterCode, nil
	case PurposeBindEmail, "enroll", "bind_source", "bind_target", pkgmail.SceneAuthBindEmailCode:
		return pkgmail.SceneAuthBindEmailCode, nil
	case PurposePasswordReset, pkgmail.SceneAuthResetPasswordCode:
		return pkgmail.SceneAuthResetPasswordCode, nil
	default:
		return "", fmt.Errorf("不支持的认证邮件用途: %q", purpose)
	}
}

// MachineRPCContext 构造调用内部 MACHINE 级 MailService RPC 的干净上下文：
// 显式剥离用户 Claims 与既有出站元数据（避免触发 machine_forbids_user 拒绝），
// 同时保留目标租户、规范化语言、链路追踪上下文与超时预算。
func MachineRPCContext(ctx context.Context, tenantID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		tid = tenant.FromTenant(ctx)
	}
	base := jwt.WithClaims(ctx, nil)
	base = metadata.NewOutgoingContext(base, metadata.New(nil))
	base = tenant.WithTenant(base, tid)
	base = i18n.WithLocale(base, pkgmail.NormalizeLocale(i18n.FromLocale(ctx)))
	return base
}

// Send 使用默认登录验证码场景投递验证码邮件。
func (s *SystemSender) Send(ctx context.Context, to, code string) error {
	return s.SendWithPurpose(ctx, to, code, PurposeLogin)
}

// SendWithPurpose 将认证用途映射为标准场景编码，以 MACHINE 身份与 ephemeral=true 调用 MailService.SendMail。
func (s *SystemSender) SendWithPurpose(ctx context.Context, to, code, purpose string) error {
	if s == nil || s.client == nil {
		return errors.New("邮件服务未配置")
	}
	recipient, err := pkgmail.ValidateEmailAddress(to)
	if err != nil {
		return errors.New("收件人邮箱格式无效")
	}
	if len(code) != 6 || strings.Trim(code, "0123456789") != "" {
		return errors.New("验证码格式无效")
	}
	sceneCode, err := SceneCodeForPurpose(purpose)
	if err != nil {
		return err
	}
	tenantID := tenant.FromTenant(ctx)
	if !tenant.IsValidTenantID(tenantID) {
		return errors.New("租户标识无效")
	}
	locale := pkgmail.NormalizeLocale(i18n.FromLocale(ctx))

	rpcCtx := MachineRPCContext(ctx, tenantID)
	var cancel context.CancelFunc
	if _, hasDeadline := rpcCtx.Deadline(); !hasDeadline {
		rpcCtx, cancel = context.WithTimeout(rpcCtx, DeliveryTimeout)
		defer cancel()
	}

	resp, err := s.client.SendMail(rpcCtx, &mailv1.SendMailRequest{
		TenantId:  tenantID,
		SceneCode: sceneCode,
		Locale:    locale,
		To:        recipient,
		Variables: map[string]string{
			"code":           code,
			"expiresMinutes": defaultCodeExpiresMinutes,
			"email":          recipient,
		},
		Ephemeral: true,
	}, pkgrpc.WithoutRetry())
	if err != nil {
		// 仅记录场景、租户与状态码，严禁在日志中输出验证码明文或收件人原文。
		logger.Component("auth.mail.system").Error(rpcCtx, "system mail delivery failed",
			logger.Event("auth.mail.system.delivery.failed"),
			logger.String("scene_code", sceneCode),
			logger.String(logger.FieldGRPCCode, status.Code(err).String()),
		)
		return fmt.Errorf("邮件服务投递失败（%s）: %w", status.Code(err).String(), err)
	}
	if resp == nil || !resp.GetAccepted() {
		logger.Component("auth.mail.system").Error(rpcCtx, "system mail delivery not accepted",
			logger.Event("auth.mail.system.delivery.rejected"),
			logger.String("scene_code", sceneCode),
		)
		return errors.New("邮件服务未受理投递请求")
	}
	return nil
}

// RuntimeAvailable 探测当前租户在 System 邮件中心的实时发信就绪状态。
func (s *SystemSender) RuntimeAvailable(ctx context.Context) (bool, error) {
	if s == nil {
		return false, errors.New("邮件服务未配置")
	}
	return CheckRuntimeStatus(ctx, s.client)
}

// CheckRuntimeStatus 以 MACHINE 身份探测指定租户在 System 邮件中心的实时发信就绪状态。
func CheckRuntimeStatus(ctx context.Context, client mailv1.MailServiceClient) (bool, error) {
	if client == nil {
		return false, errors.New("邮件服务未配置")
	}
	tenantID := tenant.FromTenant(ctx)
	if !tenant.IsValidTenantID(tenantID) {
		return false, errors.New("租户标识无效")
	}
	rpcCtx, cancel := context.WithTimeout(MachineRPCContext(ctx, tenantID), runtimeStatusTimeout)
	defer cancel()

	resp, err := client.GetRuntimeStatus(rpcCtx, &mailv1.GetRuntimeStatusRequest{
		TenantId: tenantID,
	})
	if err != nil {
		logger.Component("auth.mail.system").Error(rpcCtx, "system mail runtime status probe failed",
			logger.Event("auth.mail.system.runtime_probe.failed"),
			logger.String(logger.FieldGRPCCode, status.Code(err).String()),
		)
		return false, err
	}
	if resp == nil {
		return false, nil
	}
	return resp.GetAvailable(), nil
}
