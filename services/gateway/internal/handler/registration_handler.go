// Package handler 桥接注册查重与注册邮箱验证码契约。
package handler

import (
	"context"
	"net/http"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

type registrationCheckVO struct {
	TenantID string `json:"tenant_id"`
	Field    string `json:"field" validate:"required,oneof=account email" label:"检查字段" label_en:"Field to check"`
	Value    string `json:"value" validate:"required,max=254" label:"账号或邮箱" label_en:"Account or email"`
}

type registrationCodeVO struct {
	TenantID    string `json:"tenant_id"`
	Account     string `json:"account" validate:"max=254" label:"账号" label_en:"Account"`
	Email       string `json:"email" validate:"required,email,max=254" label:"邮箱" label_en:"Email"`
	CaptchaKey  string `json:"captcha_key" validate:"required,max=128" label:"验证码标识" label_en:"CAPTCHA key"`
	CaptchaCode string `json:"captcha_code" validate:"required,len=4" label:"图形验证码" label_en:"CAPTCHA code"`
}

func handleRegistrationCheck(s *svc.ServiceContext) http.HandlerFunc {
	bridge := HandleJSONToGRPC(func() any { return s.AuthClient }, errAuthUnavailable,
		func(ctx context.Context, in *registrationCheckVO) (*authv1.CheckRegistrationRequest, error) {
			ip, _ := ctx.Value(emailIPKey{}).(string)
			return &authv1.CheckRegistrationRequest{TenantId: in.TenantID, Field: in.Field, Value: in.Value, ClientIp: ip}, nil
		}, func(ctx context.Context, in *authv1.CheckRegistrationRequest, opts ...grpc.CallOption) (*authv1.CheckRegistrationResponse, error) {
			return s.AuthClient.CheckRegistration(ctx, in, append(opts, pkgrpc.WithoutRetry())...)
		}, func(in *authv1.CheckRegistrationResponse) map[string]bool {
			return map[string]bool{"available": in.Available}
		})
	return func(w http.ResponseWriter, r *http.Request) {
		bridge(w, r.WithContext(context.WithValue(r.Context(), emailIPKey{}, emailClientIP(r, s.Config.TrustedProxyCIDRs))))
	}
}

func handleRegistrationCode(s *svc.ServiceContext) http.HandlerFunc {
	bridge := HandleJSONToGRPC(func() any { return s.AuthClient }, errAuthUnavailable,
		func(ctx context.Context, in *registrationCodeVO) (*authv1.SendRegistrationCodeRequest, error) {
			ip, _ := ctx.Value(emailIPKey{}).(string)
			return &authv1.SendRegistrationCodeRequest{TenantId: in.TenantID, Account: in.Account, Email: in.Email, CaptchaKey: in.CaptchaKey, CaptchaCode: in.CaptchaCode, ClientIp: ip}, nil
		}, func(ctx context.Context, in *authv1.SendRegistrationCodeRequest, opts ...grpc.CallOption) (*authv1.EmailCodeResponse, error) {
			return s.AuthClient.SendRegistrationCode(ctx, in, append(opts, pkgrpc.WithoutRetry())...)
		}, func(in *authv1.EmailCodeResponse) emailVerifyVO {
			return emailVerifyVO{Accepted: in.Accepted, Transaction: in.Transaction, RetryAfterSeconds: in.RetryAfterSeconds}
		})
	return func(w http.ResponseWriter, r *http.Request) {
		bridge(w, r.WithContext(context.WithValue(r.Context(), emailIPKey{}, emailClientIP(r, s.Config.TrustedProxyCIDRs))))
	}
}
