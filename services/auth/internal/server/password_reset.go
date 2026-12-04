// Package server 暴露匿名密码重置的 Auth RPC 契约。
package server

import (
	"context"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/services/auth/internal/logic"
)

// SendPasswordResetCode 受理邮箱验证码发送请求。
func (s *AuthServer) SendPasswordResetCode(ctx context.Context, req *authv1.SendPasswordResetCodeRequest) (*authv1.EmailCodeResponse, error) {
	return logic.NewEmailLogic(s.svcCtx).SendPasswordResetCode(ctx, req)
}

// ConfirmPasswordReset 核验验证码并重置密码。
func (s *AuthServer) ConfirmPasswordReset(ctx context.Context, req *authv1.ConfirmPasswordResetRequest) (*authv1.ConfirmPasswordResetResponse, error) {
	return logic.NewEmailLogic(s.svcCtx).ConfirmPasswordReset(ctx, req)
}
