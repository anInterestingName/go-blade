// Package handler 验证可选 AI 上游缺失时桥接路由仍可注册并返回统一业务错误。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type aiTestSystemMock struct {
	systemv1.SystemServiceClient
}

func (aiTestSystemMock) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       req.GetUserId(),
			TenantId: tenant.FromTenant(ctx),
			Status:   1,
		},
		Roles: []string{"administrator"},
	}, nil
}

func TestAIHandlers_MissingUpstream(t *testing.T) {
	ctx := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-ai-missing-upstream-secret"}})
	t.Cleanup(ctx.Close)
	ctx.SystemClient = aiTestSystemMock{}

	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, ctx)

	token, err := ctx.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "000000", UserID: 1})
	require.NoError(t, err)

	cases := []struct {
		name         string
		method       string
		path         string
		body         string
		expectedCode int
	}{
		{
			name:         "list",
			method:       http.MethodGet,
			path:         "/blade-ai/prompt/list",
			expectedCode: http.StatusServiceUnavailable,
		},
		{
			name:         "create",
			method:       http.MethodPost,
			path:         "/blade-ai/prompt/create",
			body:         `{"promptName":"n","promptCode":"c","promptType":"TEXT","publishMode":1}`,
			expectedCode: xerr.ServerCommonError,
		},
		{
			name:         "publish",
			method:       http.MethodPost,
			path:         "/blade-ai/prompt/publish",
			body:         `{"id":"1","lockVersion":"0","changeNote":"note"}`,
			expectedCode: http.StatusServiceUnavailable,
		},
		{
			name:         "rollback",
			method:       http.MethodPost,
			path:         "/blade-ai/prompt/rollback",
			body:         `{"id":"1","targetVersionId":"1","lockVersion":"0","changeNote":"note"}`,
			expectedCode: http.StatusServiceUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
			req.Header.Set(tenant.HeaderTenantID, "000000")
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			w := httptest.NewRecorder()
			web.ServeHTTP(w, req)

			var body struct {
				Code    int
				Success bool
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Success || body.Code != tc.expectedCode {
				t.Fatalf("unexpected result: status=%d body=%s", w.Code, w.Body.String())
			}
		})
	}
}
