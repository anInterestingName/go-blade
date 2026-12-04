// Package server 实现认证微服务的 gRPC 契约。
package server

import (
	"context"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/logic"
)

// GetBrowserSessionConfig 返回浏览器会话开关和服务端期限。
func (s *AuthServer) GetBrowserSessionConfig(ctx context.Context, _ *authv1.BrowserSessionConfigRequest) (*authv1.BrowserSessionConfigResponse, error) {
	return logic.NewBrowserSessionLogic(s.svcCtx).Config(ctx), nil
}

// LoginBrowserSession 通过完整认证建立本地浏览器会话。
func (s *AuthServer) LoginBrowserSession(ctx context.Context, req *authv1.BrowserSessionLoginRequest) (*authv1.BrowserSessionResponse, error) {
	out, err := logic.NewBrowserSessionLogic(s.svcCtx).Login(ctx, req)
	return out, xerr.ToGrpcError(err)
}

// RefreshBrowserSession 原子轮换浏览器恢复凭据。
func (s *AuthServer) RefreshBrowserSession(ctx context.Context, req *authv1.BrowserSessionCredentialRequest) (*authv1.BrowserSessionResponse, error) {
	out, err := logic.NewBrowserSessionLogic(s.svcCtx).Refresh(ctx, req)
	return out, xerr.ToGrpcError(err)
}

// LogoutBrowserSession 撤销当前浏览器会话族。
func (s *AuthServer) LogoutBrowserSession(ctx context.Context, req *authv1.BrowserSessionCredentialRequest) (*authv1.BrowserSessionLogoutResponse, error) {
	out, err := logic.NewBrowserSessionLogic(s.svcCtx).Logout(ctx, req)
	return out, xerr.ToGrpcError(err)
}
