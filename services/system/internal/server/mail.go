// Package server 实现系统微服务对外与内部 gRPC 契约（含 MailService）。
package server

import (
	"context"
	"strings"
	"sync"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	sysmail "github.com/go-blade/services/system/internal/mail"
	"github.com/go-blade/services/system/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// MailServer 实现 mailv1.MailServiceServer 契约（BE-03 挂载通道、策略与四段诊断 RPC，BE-04 补齐品牌、模板、日志与内部发信）。
type MailServer struct {
	mailv1.UnimplementedMailServiceServer
	svcCtx  *svc.ServiceContext
	mu      sync.Mutex
	mailSvc *sysmail.Service
}

var _ mailv1.MailServiceServer = (*MailServer)(nil)

// MailServerOption 定义构造 MailServer 时的可选注入项。
type MailServerOption func(*MailServer)

// WithMailService 注入自定义系统邮件领域服务实例（用于单元测试或自定义传输驱动装配）。
func WithMailService(s *sysmail.Service) MailServerOption {
	return func(m *MailServer) {
		if s != nil {
			m.mailSvc = s
		}
	}
}

// NewMailServer 构造 MailServer 实例。
func NewMailServer(svcCtx *svc.ServiceContext, opts ...MailServerOption) *MailServer {
	s := &MailServer{svcCtx: svcCtx}
	if svcCtx != nil && svcCtx.MailService != nil {
		s.mailSvc = svcCtx.MailService
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.mailSvc == nil && svcCtx != nil && svcCtx.DB != nil {
		s.mailSvc = newFallbackMailService(svcCtx)
	}
	return s
}

func newFallbackMailService(svcCtx *svc.ServiceContext) *sysmail.Service {
	var rds sysmail.RedisStore
	if svcCtx.Redis != nil {
		rds = svcCtx.Redis
	}
	return sysmail.NewService(sysmail.ServiceOptions{
		DB:      svcCtx.DB,
		Redis:   rds,
		Keyring: svcCtx.MailKeyring,
		Config:  svcCtx.Config.Mail,
	})
}

func (s *MailServer) resolveMailService() (*sysmail.Service, error) {
	if s == nil {
		return nil, xerr.NewCode(xerr.MailUnavailable)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.mailSvc != nil {
		return s.mailSvc, nil
	}
	if s.svcCtx != nil && s.svcCtx.MailService != nil {
		s.mailSvc = s.svcCtx.MailService
		return s.mailSvc, nil
	}
	if s.svcCtx != nil && s.svcCtx.DB != nil {
		s.mailSvc = newFallbackMailService(s.svcCtx)
		return s.mailSvc, nil
	}
	return nil, xerr.NewCode(xerr.MailUnavailable)
}

func extractMailTenant(ctx context.Context) (string, error) {
	tid := strings.TrimSpace(tenant.FromTenant(ctx))
	if !tenant.IsValidTenantID(tid) {
		return "", xerr.NewCodeError(xerr.RequestParamError, "租户标识无效")
	}
	return tid, nil
}

// GetMailOverview 查询当前租户发信策略、生效渠道安全摘要、密钥环状态与服务商预设清单。
func (s *MailServer) GetMailOverview(ctx context.Context, _ *mailv1.GetMailOverviewRequest) (*mailv1.MailOverview, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.GetMailOverview(ctx, tenantID, i18n.FromLocale(ctx))
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// UpdateMailPolicy 更新当前租户邮件发信策略（INHERIT_PLATFORM / CUSTOM / DISABLED）。
func (s *MailServer) UpdateMailPolicy(ctx context.Context, req *mailv1.UpdateMailPolicyRequest) (*mailv1.MailOverview, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空"))
	}
	resp, err := mailSvc.UpdateMailPolicy(ctx, tenantID, req.GetChannelMode(), req.GetRevision(), i18n.FromLocale(ctx))
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// ListMailChannels 查询当前租户脱敏发信通道列表（绝不返回凭据密文或明文）。
func (s *MailServer) ListMailChannels(ctx context.Context, req *mailv1.ListMailChannelsRequest) (*mailv1.ListMailChannelsResponse, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	provider := ""
	if req != nil {
		provider = req.GetProvider()
	}
	records, err := mailSvc.ListChannels(ctx, tenantID, provider)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return &mailv1.ListMailChannelsResponse{Records: records}, nil
}

// SaveMailChannel 新增或修改当前租户发信通道并加密保存凭据。
func (s *MailServer) SaveMailChannel(ctx context.Context, req *mailv1.SaveMailChannelRequest) (*mailv1.MailChannel, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.SaveChannel(ctx, tenantID, req)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// ActivateMailChannel 在事务内排他启用目标通道并停用同租户其他活跃通道。
func (s *MailServer) ActivateMailChannel(ctx context.Context, req *mailv1.MailChannelActionRequest) (*mailv1.MailChannel, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空"))
	}
	resp, err := mailSvc.ActivateChannel(ctx, tenantID, snowflake.ID(req.GetId()), req.GetRevision())
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// DeactivateMailChannel 停用当前活跃发信通道。
func (s *MailServer) DeactivateMailChannel(ctx context.Context, req *mailv1.MailChannelActionRequest) (*mailv1.MailChannel, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空"))
	}
	resp, err := mailSvc.DeactivateChannel(ctx, tenantID, snowflake.ID(req.GetId()), req.GetRevision())
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// DeleteMailChannel 逻辑删除未启用发信通道并物理清理关联凭据。
func (s *MailServer) DeleteMailChannel(ctx context.Context, req *mailv1.DeleteMailChannelRequest) (*mailv1.DeleteMailChannelResponse, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "请求参数不能为空"))
	}
	resp, err := mailSvc.DeleteChannel(ctx, tenantID, snowflake.ID(req.GetId()), req.GetRevision())
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// DiagnoseMailChannel 执行四段连通性诊断与可选测试发信。
func (s *MailServer) DiagnoseMailChannel(ctx context.Context, req *mailv1.DiagnoseMailChannelRequest) (*mailv1.DiagnoseMailChannelResponse, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	if req == nil {
		req = &mailv1.DiagnoseMailChannelRequest{}
	}
	effectiveReq := &mailv1.DiagnoseMailChannelRequest{
		ChannelId:     req.GetChannelId(),
		TestRecipient: req.GetTestRecipient(),
		Locale:        req.GetLocale(),
		SceneCode:     req.GetSceneCode(),
	}
	if strings.TrimSpace(effectiveReq.Locale) == "" {
		effectiveReq.Locale = i18n.FromLocale(ctx)
	}
	resp, err := mailSvc.DiagnoseChannel(ctx, tenantID, effectiveReq)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// GetMailBrandProfile 查询当前租户全局邮件品牌外观配置。
func (s *MailServer) GetMailBrandProfile(ctx context.Context, _ *mailv1.GetMailBrandProfileRequest) (*mailv1.MailBrandProfile, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.GetBrandProfile(ctx, tenantID)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// SaveMailBrandProfile 保存当前租户全局邮件品牌外观配置。
func (s *MailServer) SaveMailBrandProfile(ctx context.Context, req *mailv1.SaveMailBrandProfileRequest) (*mailv1.MailBrandProfile, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.SaveBrandProfile(ctx, tenantID, req)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// ListMailTemplates 查询全部内置场景与语言的生效邮件模板列表。
func (s *MailServer) ListMailTemplates(ctx context.Context, req *mailv1.ListMailTemplatesRequest) (*mailv1.ListMailTemplatesResponse, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	sceneCode, locale := "", ""
	if req != nil {
		sceneCode = req.GetSceneCode()
		locale = req.GetLocale()
	}
	resp, err := mailSvc.ListTemplates(ctx, tenantID, sceneCode, locale)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// SaveMailTemplate 保存当前租户指定场景与语言的自定义邮件模板。
func (s *MailServer) SaveMailTemplate(ctx context.Context, req *mailv1.SaveMailTemplateRequest) (*mailv1.MailTemplate, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.SaveTemplate(ctx, tenantID, req)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// PreviewMailTemplate 实时渲染并清洗未保存的邮件模板草稿预览。
func (s *MailServer) PreviewMailTemplate(ctx context.Context, req *mailv1.PreviewMailTemplateRequest) (*mailv1.PreviewMailTemplateResponse, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.PreviewTemplate(ctx, tenantID, req)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// ResetMailTemplate 清除租户覆盖记录并恢复指定场景与语言模板为系统默认。
func (s *MailServer) ResetMailTemplate(ctx context.Context, req *mailv1.ResetMailTemplateRequest) (*mailv1.MailTemplate, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.ResetTemplate(ctx, tenantID, req)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// ListMailDeliveryLogs 分页查询当前租户脱敏邮件发送记录。
func (s *MailServer) ListMailDeliveryLogs(ctx context.Context, req *mailv1.ListMailDeliveryLogsRequest) (*mailv1.ListMailDeliveryLogsResponse, error) {
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	tenantID, err := extractMailTenant(ctx)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.ListDeliveryLogs(ctx, tenantID, req)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// SendMail 内部机器直发事务性邮件（仅允许已认证的 auth 与 desk 服务以 MACHINE 身份调用）。
func (s *MailServer) SendMail(ctx context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
	if err := validateMailSendCaller(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "发信请求不能为空")
	}
	tenantID, err := validateMailMachineTenant(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	effectiveReq := &mailv1.SendMailRequest{
		TenantId:  tenantID,
		SceneCode: req.GetSceneCode(),
		Locale:    req.GetLocale(),
		To:        req.GetTo(),
		Variables: req.GetVariables(),
		Ephemeral: req.GetEphemeral(),
	}
	if strings.TrimSpace(effectiveReq.Locale) == "" {
		effectiveReq.Locale = i18n.FromLocale(ctx)
	}
	resp, err := mailSvc.SendMail(ctx, effectiveReq)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// GetRuntimeStatus 内部机器探测指定租户邮件发信就绪态（仅允许已认证的 auth 服务以 MACHINE 身份调用）。
func (s *MailServer) GetRuntimeStatus(ctx context.Context, req *mailv1.GetRuntimeStatusRequest) (*mailv1.GetRuntimeStatusResponse, error) {
	if err := validateMailMachineCaller(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "状态探测请求不能为空")
	}
	tenantID, err := validateMailMachineTenant(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	mailSvc, err := s.resolveMailService()
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	resp, err := mailSvc.GetRuntimeStatus(ctx, tenantID)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}
	return resp, nil
}

// MailServiceServer 返回绑定当前 ServiceContext 的 MailServiceServer 实例，供 System RPC 启动器自动挂载。
func (s *SystemServer) MailServiceServer() mailv1.MailServiceServer {
	if s == nil {
		return NewMailServer(nil)
	}
	return NewMailServer(s.svcCtx)
}

func validateMailMachineCaller(ctx context.Context) error {
	return validateMailMachineCallers(ctx, "auth")
}

func validateMailSendCaller(ctx context.Context) error {
	return validateMailMachineCallers(ctx, "auth", "desk")
}

func validateMailMachineCallers(ctx context.Context, allowed ...string) error {
	md, hasMD := metadata.FromIncomingContext(ctx)
	if jwt.FromClaims(ctx) != nil || (hasMD && pkgrpc.HasUserIdentityMetadata(md)) {
		return status.Error(codes.PermissionDenied, "机器身份邮件接口禁止携带用户上下文")
	}
	caller := pkgrpc.MachineCaller(ctx)
	if caller == "" {
		return status.Error(codes.Unauthenticated, "缺少已授权的机器身份")
	}
	for _, a := range allowed {
		if caller == a {
			return nil
		}
	}
	return status.Error(codes.PermissionDenied, "调用方无内部邮件发信权限")
}

func validateMailMachineTenant(ctx context.Context, rawTenantID string) (string, error) {
	tenantID := rawTenantID
	if strings.TrimSpace(tenantID) != tenantID || jwt.RPCTenantScope(tenantID) == "" {
		return "", status.Error(codes.InvalidArgument, "租户标识无效")
	}
	if ctxTenant, ok := tenant.ExplicitFromTenant(ctx); ok && ctxTenant != tenantID {
		return "", status.Error(codes.PermissionDenied, "租户标识与调用上下文不匹配")
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if tids := md.Get(pkgrpc.MetadataTenantID); len(tids) > 0 && (len(tids) != 1 || tids[0] != tenantID) {
			return "", status.Error(codes.PermissionDenied, "租户标识与调用上下文不匹配")
		}
	}
	return tenantID, nil
}
