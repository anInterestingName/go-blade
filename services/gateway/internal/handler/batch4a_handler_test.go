package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type reportUsualLogsStub struct {
	systemv1.SystemServiceClient
	lastReq *systemv1.ReportUsualLogsRequest
}

func (s *reportUsualLogsStub) ReportUsualLogs(_ context.Context, in *systemv1.ReportUsualLogsRequest, _ ...grpc.CallOption) (*systemv1.ReportUsualLogsResponse, error) {
	s.lastReq = in
	return &systemv1.ReportUsualLogsResponse{Accepted: int64(len(in.GetLogs()))}, nil
}

// TestHandleReportUsualLogs_ExtractClientIPTrustBoundary 验证日志上报按可信代理 CIDR 提取客户端 IP，防止伪造 XFF。
func TestHandleReportUsualLogs_ExtractClientIPTrustBoundary(t *testing.T) {
	const payload = `{"logs":[{"type":"error","message":"boom","url":"https://example.invalid/app"}]}`

	t.Run("untrusted peer ignores spoofed XFF", func(t *testing.T) {
		stub := &reportUsualLogsStub{}
		svcCtx := &svc.ServiceContext{
			Config:       config.Config{TrustedProxyCIDRs: []string{"10.0.0.0/24"}},
			SystemClient: stub,
		}
		req := httptest.NewRequest(http.MethodPost, "/blade-system/log/usual/report", strings.NewReader(payload))
		req.RemoteAddr = "192.0.2.50:43210"
		req.Header.Add("X-Forwarded-For", "203.0.113.99")
		req = req.WithContext(pkgmiddleware.WithClaims(tenant.WithTenant(req.Context(), "100001"), &jwt.BladeClaims{
			UserID:   1001,
			TenantID: "100001",
		}))

		rec := httptest.NewRecorder()
		handleReportUsualLogs(svcCtx)(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.NotNil(t, stub.lastReq)
		require.Equal(t, "192.0.2.50", stub.lastReq.GetClientIp())
	})

	t.Run("trusted proxy extracts real client IP across multiline XFF", func(t *testing.T) {
		stub := &reportUsualLogsStub{}
		svcCtx := &svc.ServiceContext{
			Config:       config.Config{TrustedProxyCIDRs: []string{"10.0.0.0/24"}},
			SystemClient: stub,
		}
		req := httptest.NewRequest(http.MethodPost, "/blade-system/log/usual/report", strings.NewReader(payload))
		req.RemoteAddr = "10.0.0.2:54321"
		req.Header.Add("X-Forwarded-For", "203.0.113.7")
		req.Header.Add("X-Forwarded-For", "198.51.100.25, 10.0.0.3")
		req = req.WithContext(pkgmiddleware.WithClaims(tenant.WithTenant(req.Context(), "100001"), &jwt.BladeClaims{
			UserID:   1002,
			TenantID: "100001",
		}))

		rec := httptest.NewRecorder()
		handleReportUsualLogs(svcCtx)(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.NotNil(t, stub.lastReq)
		require.Equal(t, "198.51.100.25", stub.lastReq.GetClientIp())
	})
}
