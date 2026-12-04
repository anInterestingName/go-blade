// Package server 将邮箱 RPC 委托给所有入口共享的认证业务规则。
package server

import (
	"context"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/services/auth/internal/logic"
)

// RecoverEmail 执行管理员身份复核并记录限时恢复审计。
func (s *AuthServer) RecoverEmail(ctx context.Context, req *authv1.RecoverEmailRequest) (*authv1.RecoverEmailResponse, error) {
	return logic.NewEmailLogic(s.svcCtx).RecoverEmail(ctx, req)
}

// GetEmailLoginConfig 通过统一邮箱逻辑执行认证策略。
func (s *AuthServer) GetEmailLoginConfig(ctx context.Context, req *authv1.EmailConfigRequest) (*authv1.EmailConfigResponse, error) {
	return logic.NewEmailLogic(s.svcCtx).GetEmailLoginConfig(ctx, req)
}

// SendEmailCode 通过统一邮箱逻辑执行认证策略。
func (s *AuthServer) SendEmailCode(ctx context.Context, req *authv1.SendEmailCodeRequest) (*authv1.EmailCodeResponse, error) {
	return logic.NewEmailLogic(s.svcCtx).SendEmailCode(ctx, req)
}

// VerifyEmailCode 通过统一邮箱逻辑执行认证策略。
func (s *AuthServer) VerifyEmailCode(ctx context.Context, req *authv1.VerifyEmailCodeRequest) (*authv1.EmailCodeResponse, error) {
	return logic.NewEmailLogic(s.svcCtx).VerifyEmailCode(ctx, req)
}

// GetEmailBinding 通过统一邮箱逻辑执行认证策略。
func (s *AuthServer) GetEmailBinding(ctx context.Context, req *authv1.EmailConfigRequest) (*authv1.EmailBindingResponse, error) {
	return logic.NewEmailLogic(s.svcCtx).GetEmailBinding(ctx, req)
}

// RemoveEmailBinding 通过统一邮箱逻辑执行认证策略。
func (s *AuthServer) RemoveEmailBinding(ctx context.Context, req *authv1.RemoveEmailBindingRequest) (*authv1.EmailBindingResponse, error) {
	return logic.NewEmailLogic(s.svcCtx).RemoveEmailBinding(ctx, req)
}
