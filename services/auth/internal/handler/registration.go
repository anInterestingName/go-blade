// Package handler 提供认证服务直连注册校验入口。
package handler

import (
	"net"
	"net/http"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/services/auth/internal/logic"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/zeromicro/go-zero/rest/httpx"
)

func registrationIP(r *http.Request) string {
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return ip
}

func registrationCheckHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			TenantID string `json:"tenant_id,optional"`
			Field    string `json:"field"`
			Value    string `json:"value"`
		}
		if err := httpx.Parse(r, &req); err != nil {
			response.ResultResponse(r.Context(), w, nil, err)
			return
		}
		out, err := logic.NewRegisterLogic(r.Context(), s).CheckRegistration(r.Context(), &authv1.CheckRegistrationRequest{TenantId: req.TenantID, Field: req.Field, Value: req.Value, ClientIp: registrationIP(r)})
		response.ResultResponse(r.Context(), w, out, err)
	}
}

func registrationCodeHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			TenantID    string `json:"tenant_id,optional"`
			Account     string `json:"account"`
			Email       string `json:"email"`
			CaptchaKey  string `json:"captcha_key"`
			CaptchaCode string `json:"captcha_code"`
		}
		if err := httpx.Parse(r, &req); err != nil {
			response.ResultResponse(r.Context(), w, nil, err)
			return
		}
		out, err := logic.NewRegisterLogic(r.Context(), s).SendRegistrationCode(r.Context(), &authv1.SendRegistrationCodeRequest{TenantId: req.TenantID, Account: req.Account, Email: req.Email, CaptchaKey: req.CaptchaKey, CaptchaCode: req.CaptchaCode, ClientIp: registrationIP(r)})
		response.ResultResponse(r.Context(), w, out, err)
	}
}
