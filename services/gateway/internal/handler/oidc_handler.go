// Package handler 实现统一网关 HTTP 与认证 RPC 的桥接。
package handler

import (
	"context"
	"net/http"
	"strings"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

func handleConsentDecision(svcCtx *svc.ServiceContext) http.HandlerFunc {
	type decision struct {
		Challenge      string   `json:"consent_challenge"`
		ChallengeCamel string   `json:"consentChallenge"`
		Scope          []string `json:"grant_scope"`
		ScopeCamel     []string `json:"grantScope"`
		Reject         bool     `json:"reject"`
		Remember       bool     `json:"remember"`
		RememberFor    int64    `json:"remember_for"`
	}
	return HandleJSONToGRPC(func() any { return svcCtx.AuthClient }, errAuthUnavailable,
		func(ctx context.Context, in *decision) (*authv1.AcceptConsentChallengeRequest, error) {
			if in.Challenge == "" {
				in.Challenge = in.ChallengeCamel
			}
			if strings.TrimSpace(in.Challenge) == "" {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "授权挑战不能为空")
			}
			if len(in.Scope) == 0 {
				in.Scope = in.ScopeCamel
			}
			return &authv1.AcceptConsentChallengeRequest{ConsentChallenge: in.Challenge, GrantScope: in.Scope, Reject: in.Reject, Remember: in.Remember, RememberFor: in.RememberFor}, nil
		},
		func(ctx context.Context, in *authv1.AcceptConsentChallengeRequest, opts ...grpc.CallOption) (*authv1.AcceptConsentChallengeResponse, error) {
			opts = append(opts, pkgrpc.WithoutRetry())
			return svcCtx.AuthClient.AcceptConsentChallenge(ctx, in, opts...)
		},
		func(res *authv1.AcceptConsentChallengeResponse) map[string]string {
			return map[string]string{"redirect_to": res.RedirectTo}
		})
}
