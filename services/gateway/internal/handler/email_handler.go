// Package handler 提供邮箱验证码登录与受保护绑定的泛型桥接。
package handler

import (
	"context"
	"net"
	"net/http"
	"strings"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

type emailIPKey struct{}
type emailSendRequest struct {
	Email          string `json:"email"`
	Account        string `json:"account"`
	LoginChallenge string `json:"loginChallenge"`
	Transaction    string `json:"transaction" validate:"max=64" label_en:"Transaction"`
	Password       string `json:"password"`
	CaptchaKey     string `json:"captchaKey" validate:"required" label_en:"CAPTCHA key"`
	CaptchaCode    string `json:"captchaCode" validate:"required" label_en:"CAPTCHA code"`
}
type emailVerifyRequest struct {
	Email       string `json:"email"`
	Account     string `json:"account"`
	Password    string `json:"password"`
	Transaction string `json:"transaction"`
	Code        string `json:"emailCode" validate:"required,len=6" label_en:"Email verification code"`
}
type emailVerifyVO struct {
	Accepted          bool           `json:"accepted"`
	Transaction       string         `json:"transaction,omitempty"`
	NextAction        string         `json:"nextAction,omitempty"`
	RetryAfterSeconds int32          `json:"retryAfterSeconds,omitempty"`
	Reused            bool           `json:"reused"`
	Token             *TokenResultVO `json:"token,omitempty"`
}

func emailPurposeFromPath(path string) string {
	switch {
	case strings.HasPrefix(path, "/blade-auth/email/enrollment/"):
		return "enroll"
	case strings.HasPrefix(path, "/blade-auth/email/binding/"):
		return "bind"
	case strings.HasPrefix(path, "/blade-auth/email/code/"):
		return "login"
	default:
		return ""
	}
}

func handleSendEmailCode(sc *svc.ServiceContext) http.HandlerFunc {
	available := func() any { return sc.AuthClient }
	makeSender := func(purpose string) http.HandlerFunc {
		bridge := HandleJSONToGRPC(available, errAuthUnavailable, func(ctx context.Context, in *emailSendRequest) (*authv1.SendEmailCodeRequest, error) {
			ip, _ := ctx.Value(emailIPKey{}).(string)
			return &authv1.SendEmailCodeRequest{Email: in.Email, Purpose: purpose, Password: in.Password, CaptchaKey: in.CaptchaKey, CaptchaCode: in.CaptchaCode, ClientIp: ip, Account: in.Account, LoginChallenge: in.LoginChallenge, Transaction: in.Transaction}, nil
		}, func(ctx context.Context, in *authv1.SendEmailCodeRequest, opts ...grpc.CallOption) (*authv1.EmailCodeResponse, error) {
			opts = append(opts, pkgrpc.WithoutRetry())
			return sc.AuthClient.SendEmailCode(ctx, in, opts...)
		}, func(in *authv1.EmailCodeResponse) emailVerifyVO {
			return emailVerifyVO{Accepted: in.Accepted, Transaction: in.Transaction, NextAction: in.NextAction, RetryAfterSeconds: in.RetryAfterSeconds, Reused: in.Reused}
		})
		return func(w http.ResponseWriter, r *http.Request) {
			ip := emailClientIP(r, sc.Config.TrustedProxyCIDRs)
			bridge(w, r.WithContext(context.WithValue(r.Context(), emailIPKey{}, ip)))
		}
	}
	handlers := map[string]http.HandlerFunc{
		"login":  makeSender("login"),
		"enroll": makeSender("enroll"),
		"bind":   makeSender("bind"),
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if h, ok := handlers[emailPurposeFromPath(r.URL.Path)]; ok {
			h(w, r)
			return
		}
		http.Error(w, xerr.MapErrMsg(xerr.NotFound), http.StatusNotFound)
	}
}

func handleVerifyEmailCode(sc *svc.ServiceContext) http.HandlerFunc {
	available := func() any { return sc.AuthClient }
	makeVerifier := func(purpose string) http.HandlerFunc {
		return HandleJSONToGRPC(available, errAuthUnavailable, func(ctx context.Context, in *emailVerifyRequest) (*authv1.VerifyEmailCodeRequest, error) {
			return &authv1.VerifyEmailCodeRequest{Email: in.Email, Purpose: purpose, Code: in.Code, Account: in.Account, Password: in.Password, Transaction: in.Transaction}, nil
		}, func(ctx context.Context, in *authv1.VerifyEmailCodeRequest, opts ...grpc.CallOption) (*authv1.EmailCodeResponse, error) {
			opts = append(opts, pkgrpc.WithoutRetry())
			return sc.AuthClient.VerifyEmailCode(ctx, in, opts...)
		}, func(in *authv1.EmailCodeResponse) emailVerifyVO {
			out := emailVerifyVO{Accepted: in.Accepted, Transaction: in.Transaction, NextAction: in.NextAction}
			if t := in.TokenResult; t != nil {
				out.Token = &TokenResultVO{AccessToken: t.AccessToken, RefreshToken: t.RefreshToken, TokenType: t.TokenType, ExpiresIn: t.ExpiresIn, License: t.License}
			}
			return out
		})
	}
	handlers := map[string]http.HandlerFunc{
		"login":  makeVerifier("login"),
		"enroll": makeVerifier("enroll"),
		"bind":   makeVerifier("bind"),
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if h, ok := handlers[emailPurposeFromPath(r.URL.Path)]; ok {
			h(w, r)
			return
		}
		http.Error(w, xerr.MapErrMsg(xerr.NotFound), http.StatusNotFound)
	}
}

func emailClientIP(r *http.Request, cidrs []string) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer := net.ParseIP(host)
	if peer == nil {
		return ""
	}
	trusted := func(ip net.IP) bool {
		for _, raw := range cidrs {
			_, network, err := net.ParseCIDR(raw)
			if err == nil && network.Contains(ip) {
				return true
			}
		}
		return false
	}
	if !trusted(peer) {
		return peer.String()
	}
	chain := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
	if len(chain) > 20 {
		return peer.String()
	}
	current := peer
	for i := len(chain) - 1; i >= 0 && trusted(current); i-- {
		next := net.ParseIP(strings.TrimSpace(chain[i]))
		if next == nil {
			return peer.String()
		}
		current = next
	}
	return current.String()
}
