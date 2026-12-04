// Package handler 桥接匿名邮箱密码重置接口。
package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

const passwordResetPath = "/blade-auth/password/reset/"

type passwordResetSendRequest struct {
	TenantID    string `json:"tenantId" validate:"max=12" label:"租户" label_en:"Tenant ID"`
	Email       string `json:"email" validate:"required,email,max=254" label:"邮箱" label_en:"Email"`
	CaptchaKey  string `json:"captchaKey" validate:"required,max=128" label:"验证码标识" label_en:"CAPTCHA key"`
	CaptchaCode string `json:"captchaCode" validate:"required,len=4" label:"图形验证码" label_en:"CAPTCHA code"`
}

type passwordResetConfirmRequest struct {
	TenantID        string `json:"tenantId" validate:"max=12" label:"租户" label_en:"Tenant ID"`
	Email           string `json:"email" validate:"required,email,max=254" label:"邮箱" label_en:"Email"`
	Transaction     string `json:"transaction" validate:"required,len=64" label:"重置事务" label_en:"Password reset transaction"`
	EmailCode       string `json:"emailCode" validate:"required,len=6" label:"邮箱验证码" label_en:"Email verification code"`
	NewPassword     string `json:"newPassword" validate:"required,max=64" label:"新密码" label_en:"New password"`
	ConfirmPassword string `json:"confirmPassword" validate:"required,max=64" label:"确认密码" label_en:"Confirm password"`
}

type passwordResetSendVO struct {
	Accepted          bool   `json:"accepted"`
	Transaction       string `json:"transaction"`
	RetryAfterSeconds int32  `json:"retryAfterSeconds"`
}

func handleSendPasswordResetCode(sc *svc.ServiceContext) http.HandlerFunc {
	available := func() any { return sc.AuthClient }
	send := HandleJSONToGRPC(available, errAuthUnavailable,
		func(ctx context.Context, in *passwordResetSendRequest) (*authv1.SendPasswordResetCodeRequest, error) {
			if err := validatePasswordResetTenant(ctx, in.TenantID); err != nil {
				return nil, err
			}
			ip, _ := ctx.Value(emailIPKey{}).(string)
			return &authv1.SendPasswordResetCodeRequest{TenantId: in.TenantID, Email: in.Email, CaptchaKey: in.CaptchaKey, CaptchaCode: in.CaptchaCode, ClientIp: ip}, nil
		}, func(ctx context.Context, in *authv1.SendPasswordResetCodeRequest, opts ...grpc.CallOption) (*authv1.EmailCodeResponse, error) {
			return sc.AuthClient.SendPasswordResetCode(ctx, in, append(opts, pkgrpc.WithoutRetry())...)
		}, func(out *authv1.EmailCodeResponse) passwordResetSendVO {
			return passwordResetSendVO{Accepted: out.Accepted, Transaction: out.Transaction, RetryAfterSeconds: out.RetryAfterSeconds}
		})
	return passwordResetJSON(func(w http.ResponseWriter, r *http.Request) {
		send(w, r.WithContext(context.WithValue(r.Context(), emailIPKey{}, emailClientIP(r, sc.Config.TrustedProxyCIDRs))))
	})
}

func handleConfirmPasswordReset(sc *svc.ServiceContext) http.HandlerFunc {
	available := func() any { return sc.AuthClient }
	confirm := HandleJSONToGRPC(available, errAuthUnavailable,
		func(ctx context.Context, in *passwordResetConfirmRequest) (*authv1.ConfirmPasswordResetRequest, error) {
			if err := validatePasswordResetTenant(ctx, in.TenantID); err != nil {
				return nil, err
			}
			return &authv1.ConfirmPasswordResetRequest{TenantId: in.TenantID, Email: in.Email, Transaction: in.Transaction, EmailCode: in.EmailCode, NewPassword: in.NewPassword, ConfirmPassword: in.ConfirmPassword}, nil
		}, func(ctx context.Context, in *authv1.ConfirmPasswordResetRequest, opts ...grpc.CallOption) (*authv1.ConfirmPasswordResetResponse, error) {
			return sc.AuthClient.ConfirmPasswordReset(ctx, in, append(opts, pkgrpc.WithoutRetry())...)
		}, func(out *authv1.ConfirmPasswordResetResponse) map[string]bool {
			return map[string]bool{"reset": out.GetReset_()}
		})
	return passwordResetJSON(confirm)
}

func validatePasswordResetTenant(ctx context.Context, id string) error {
	if id != "" && id != tenant.FromTenant(ctx) {
		return xerr.NewCodeError(xerr.Forbidden, "租户信息不匹配")
	}
	return nil
}

func passwordResetJSON(next http.HandlerFunc) http.HandlerFunc {
	aliases := map[string]string{
		"tenant_id": "tenantId", "captcha_key": "captchaKey", "captcha_code": "captchaCode",
		"email_code": "emailCode", "new_password": "newPassword", "confirm_password": "confirmPassword",
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		// 完整读取受限正文，防止一个合法 JSON 对象后追加的数据绕过大小检查。
		raw, err := io.ReadAll(r.Body)
		var oversized *http.MaxBytesError
		if errors.As(err, &oversized) {
			response.FailJsonWithStatus(ctx, w, http.StatusRequestEntityTooLarge, http.StatusRequestEntityTooLarge, "请求体超过 16 KiB")
			return
		}
		var body map[string]json.RawMessage
		if err != nil || json.Unmarshal(raw, &body) != nil || body == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误"))
			return
		}
		for alias, canonical := range aliases {
			if value, ok := body[alias]; ok {
				if _, duplicate := body[canonical]; duplicate {
					response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "请求字段重复"))
					return
				}
				body[canonical] = value
				delete(body, alias)
			}
		}
		// IP 不属于请求结构，桥接仅使用可信代理条件下提取的 IP。
		normalized, err := json.Marshal(body)
		if err != nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误"))
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(normalized))
		next(w, r)
	}
}
