// Package handler 验证授权查询与取消的网关 RPC 桥接。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type consentRPC struct {
	authv1.AuthServiceClient
	last *authv1.AcceptConsentChallengeRequest
}

func (c *consentRPC) AcceptConsentChallenge(ctx context.Context, in *authv1.AcceptConsentChallengeRequest, opts ...grpc.CallOption) (*authv1.AcceptConsentChallengeResponse, error) {
	c.last = in
	return &authv1.AcceptConsentChallengeResponse{RedirectTo: "https://issuer.example/continue"}, nil
}

func TestConsentBridgeCancellationAndCompatibility(t *testing.T) {
	client := &consentRPC{}
	h := handleConsentDecision(&svc.ServiceContext{AuthClient: client})
	for _, body := range []string{`{"consent_challenge":"ch","reject":true}`, `{"consentChallenge":"ch","reject":true}`} {
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/consent", strings.NewReader(body)))
		var result response.Response[map[string]string]
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Equal(t, 200, result.Code)
		require.True(t, client.last.Reject)
		require.Equal(t, "ch", client.last.ConsentChallenge)
	}
	client.last = nil
	w := httptest.NewRecorder()
	h(w, httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/consent", strings.NewReader(`{"reject":true}`)))
	require.Nil(t, client.last, "缺少 challenge 时不能转发")
}
