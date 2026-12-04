// Package handler_test 通过公开桥接入口验证校验、下游错误映射和敏感字段脱敏。
package handler_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type bridgeInput struct {
	Account string `json:"account" validate:"required" label:"账号"`
}
type bridgeOutput struct {
	Secret string `json:"secret" mask:"password"`
}

// TestHandleJSONToGRPC_ValidationErrorsAndMasking 验证公开桥接器对输入、下游失败和成功响应的完整处理。
func TestHandleJSONToGRPC_ValidationErrorsAndMasking(t *testing.T) {
	var nilClient *struct{}
	for _, tc := range []struct {
		name, body string
		client     any
		err        error
		code       int
	}{
		{"nil_client", `{"account":"alice"}`, nil, nil, 500},
		{"typed_nil_client", `{"account":"alice"}`, nilClient, nil, 500},
		{"invalid_json", `{`, true, nil, 400},
		{"invalid_fields", `{}`, true, nil, 400},
		{"business_error", `{"account":"alice"}`, true, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "账号已存在")), xerr.DataAlreadyExist},
		{"internal_error", `{"account":"alice"}`, true, status.Error(codes.Internal, "sql password=private"), 500},
		{"masked_success", `{"account":"alice"}`, true, nil, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := handler.HandleJSONToGRPC(
				func() any { return tc.client }, "服务暂不可用",
				func(ctx context.Context, in *bridgeInput) (*bridgeInput, error) { return in, nil },
				func(ctx context.Context, in *bridgeInput, opts ...grpc.CallOption) (*bridgeOutput, error) {
					return &bridgeOutput{Secret: "private-value"}, tc.err
				},
				func(in *bridgeOutput) bridgeOutput { return *in },
			)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/bridge", strings.NewReader(tc.body)))
			var result response.Response[bridgeOutput]
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
			require.Equal(t, tc.code, result.Code)
			require.NotContains(t, w.Body.String(), "private")
			if tc.code == 200 {
				require.Equal(t, "******", result.Data.Secret)
			}
		})
	}
}
