// Package response 验证统一响应、业务错误与内部异常脱敏行为。
package response

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestLocalizedResponses 验证成功、业务失败、gRPC 和内部错误的双语输出。
func TestLocalizedResponses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		code   int
		zh, en string
	}{
		{"success", nil, xerr.OK, "操作成功", "Operation succeeded"},
		{"standard", xerr.NewCode(xerr.Forbidden), xerr.Forbidden, "无权访问当前资源", "You do not have permission to access this resource"},
		{"legacy standard", xerr.NewCodeError(xerr.RequestParamError, "请求参数错误"), xerr.RequestParamError, "请求参数错误", "Invalid request parameters"},
		{"wrapped business error", fmt.Errorf("business operation failed: %w", xerr.NewCode(xerr.UserNotFound)), xerr.UserNotFound, "用户不存在", "User not found"},
		{"grpc business error", xerr.ToGrpcError(xerr.NewCode(xerr.CommercePointsInsufficient)), xerr.CommercePointsInsufficient, "可用积分不足", "Insufficient available points"},
		{"grpc default", xerr.ToGrpcError(xerr.NewCodeError(xerr.NotFound, "")), xerr.NotFound, "请求资源不存在", "The requested resource was not found"},
		{"custom business error", xerr.ToGrpcError(xerr.NewCodeError(xerr.NotFound, "自定义:详情")), xerr.NotFound, "自定义:详情", "自定义:详情"},
		{"unknown error", errors.New("private database error"), xerr.ServerCommonError, "服务器内部错误", "Internal server error"},
		{"internal grpc error", status.Error(codes.Internal, "private database error"), xerr.ServerCommonError, "服务器内部错误", "Internal server error"},
		{"encoded internal error", status.Error(codes.Internal, "BIZ_ERR:500:private database error"), xerr.ServerCommonError, "服务器内部错误", "Internal server error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for locale, want := range map[string]string{i18n.LocaleZH: tc.zh, i18n.LocaleEN: tc.en} {
				ctx := i18n.WithLocale(t.Context(), locale)
				w := httptest.NewRecorder()
				ResultResponse(ctx, w, "payload", tc.err)
				var got Response[string]
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
					t.Fatal(err)
				}
				if w.Code != http.StatusOK || got.Code != tc.code || got.Success != (tc.err == nil) || got.Msg != want || got.Data != "payload" {
					t.Errorf("locale %s returned HTTP %d, %+v, expected code %d and message %q", locale, w.Code, got, tc.code, want)
				}
			}
		})
	}
}

// TestLocalizedFailJsonWithStatus 验证中间件直接返回失败时保留 HTTP 状态并翻译标准提示。
func TestLocalizedFailJsonWithStatus(t *testing.T) {
	w := httptest.NewRecorder()
	ctx := i18n.WithLocale(t.Context(), i18n.LocaleEN)
	FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.TokenInvalid, xerr.MapErrMsg(xerr.TokenInvalid))
	var got Response[any]
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusUnauthorized || got.Code != xerr.TokenInvalid || got.Msg != "Invalid access token" {
		t.Fatalf("unexpected response: HTTP %d, %+v", w.Code, got)
	}
}

// TestResultResponse_EmailCodeRateLimit 验证邮箱发送限频保留可重试提示与业务状态。
func TestResultResponse_EmailCodeRateLimit(t *testing.T) {
	w := httptest.NewRecorder()
	message := "验证码发送过于频繁，请稍后重试"
	ResultResponse(t.Context(), w, nil, xerr.ToGrpcError(xerr.NewCodeError(http.StatusTooManyRequests, message)))
	var result Response[any]
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusOK || result.Success || result.Code != http.StatusTooManyRequests || result.Msg != message {
		t.Fatalf("邮箱发送限频应返回 429 与重试提示，实际响应为 HTTP %d %+v", w.Code, result)
	}
}

// TestResultResponse_ResourceExhaustedRedactsInternalDetails 验证底层资源异常的内部详情经过脱敏。
func TestResultResponse_ResourceExhaustedRedactsInternalDetails(t *testing.T) {
	w := httptest.NewRecorder()
	ResultResponse(t.Context(), w, nil, status.Error(codes.ResourceExhausted, "internal resource pool exhausted"))
	var result Response[any]
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Success || result.Code != xerr.ServerCommonError || result.Msg != xerr.MapErrMsg(xerr.ServerCommonError) {
		t.Fatalf("底层资源异常应返回安全提示，实际响应为 %+v", result)
	}
}

func TestResponse(t *testing.T) {
	ctx := context.Background()

	// 1. 测试成功响应包装
	w := httptest.NewRecorder()
	ResultResponse(ctx, w, "hello blade", nil)
	var resp Response[string]
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if resp.Code != 200 || !resp.Success || resp.Data != "hello blade" {
		t.Fatalf("unexpected response: %+v", resp)
	}

	// 2. 测试业务错误 CodeError
	wErr := httptest.NewRecorder()
	ResultResponse(ctx, wErr, nil, xerr.NewCodeError(xerr.TokenExpired, "token has expired"))
	var errResp Response[any]
	if err := json.Unmarshal(wErr.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if errResp.Code != xerr.TokenExpired || errResp.Success || errResp.Msg != "token has expired" {
		t.Fatalf("unexpected error response: %+v", errResp)
	}

	// 3. 测试未知系统错误：不应泄露底层 sql/path 等敏感错误字符串
	wUnknown := httptest.NewRecorder()
	ResultResponse(ctx, wUnknown, nil, errors.New("sql: access denied for user root@localhost (using password: YES)"))
	var unknownResp Response[any]
	if err := json.Unmarshal(wUnknown.Body.Bytes(), &unknownResp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if unknownResp.Code != xerr.ServerCommonError || unknownResp.Success {
		t.Fatalf("unexpected code for unknown error: %+v", unknownResp)
	}
	if unknownResp.Msg != xerr.MapErrMsg(xerr.ServerCommonError) {
		t.Fatalf("internal error leaked! msg: %s", unknownResp.Msg)
	}

	// 4. 测试 gRPC 错误映射
	wGrpc := httptest.NewRecorder()
	grpcErr := status.Error(codes.NotFound, "user entity not found")
	ResultResponse(ctx, wGrpc, nil, grpcErr)
	var grpcResp Response[any]
	if err := json.Unmarshal(wGrpc.Body.Bytes(), &grpcResp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if grpcResp.Code != xerr.NotFound || grpcResp.Msg != "user entity not found" {
		t.Fatalf("unexpected grpc mapped response: %+v", grpcResp)
	}

	// 5. 测试 gRPC 内部异常强制脱敏：禁止暴露 codes.Internal / codes.Unknown 中的原始报错或 panic 信息
	wGrpcInternal := httptest.NewRecorder()
	grpcInternalErr := status.Error(codes.Internal, "internal server error: panic runtime error: index out of range [0]")
	ResultResponse(ctx, wGrpcInternal, nil, grpcInternalErr)
	var grpcInternalResp Response[any]
	if err := json.Unmarshal(wGrpcInternal.Body.Bytes(), &grpcInternalResp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if grpcInternalResp.Code != xerr.ServerCommonError || grpcInternalResp.Msg != xerr.MapErrMsg(xerr.ServerCommonError) {
		t.Fatalf("grpc internal error was not sanitized: %+v", grpcInternalResp)
	}

	// 6. 测试业务错误经 gRPC 编码后无损还原
	wGrpcBiz := httptest.NewRecorder()
	bizRpcErr := xerr.ToGrpcError(xerr.NewCodeError(xerr.CaptchaError, "图形验证码不匹配"))
	ResultResponse(ctx, wGrpcBiz, nil, bizRpcErr)
	var grpcBizResp Response[any]
	if err := json.Unmarshal(wGrpcBiz.Body.Bytes(), &grpcBizResp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if grpcBizResp.Code != xerr.CaptchaError || grpcBizResp.Msg != "图形验证码不匹配" {
		t.Fatalf("expected restored biz code %d, got: %+v", xerr.CaptchaError, grpcBizResp)
	}
}

func TestIPage(t *testing.T) {
	records := []string{"item1", "item2"}
	page := NewIPage(records, 25, 1, 10)
	if page.Total != 25 || page.Pages != 3 || page.Size != 10 || page.Current != 1 {
		t.Fatalf("unexpected page calculation: %+v", page)
	}
}

// TestResultResponse_PreservesExplicitFailureData 验证业务失败携带的结构化处理结果不会丢失。
func TestResultResponse_PreservesExplicitFailureData(t *testing.T) {
	w := httptest.NewRecorder()
	ResultResponse(context.Background(), w, map[string]int{"imported": 1}, xerr.NewCodeError(xerr.RequestParamError, "第 3 行导入失败"))
	var result Response[map[string]int]
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Success || result.Code != xerr.RequestParamError || result.Data["imported"] != 1 {
		t.Fatalf("必须保留调用方显式提供的业务失败结果：%+v", result)
	}
}

type testOutboundPolicyError struct{}

func (testOutboundPolicyError) Error() string { return "outbound rpc policy missing" }

func (testOutboundPolicyError) OutboundPolicyDenied() bool { return true }

func (testOutboundPolicyError) GRPCStatus() *status.Status {
	return status.New(codes.Unimplemented, "outbound rpc policy missing")
}

// TestResultResponse_OutboundPolicyDeniedReportsAndReturns503 验证出站 RPC 策略缺失返回脱敏 503 并上报异常日志，不误导为 403。
func TestResultResponse_OutboundPolicyDeniedReportsAndReturns503(t *testing.T) {
	var reportedType string
	var reportedErr error
	SetServerErrorReporter(func(_ context.Context, errType string, rawErr error) {
		reportedType = errType
		reportedErr = rawErr
	})
	t.Cleanup(func() { SetServerErrorReporter(nil) })

	for _, tc := range []struct {
		name   string
		rawErr error
		setup  func()
	}{
		{
			name:   "interface_error",
			rawErr: testOutboundPolicyError{},
		},
		{
			name:   "registered_matcher",
			rawErr: status.Error(codes.Unimplemented, "custom policy denied"),
			setup: func() {
				SetOutboundPolicyErrorMatcher(func(err error) bool {
					st, ok := status.FromError(err)
					return ok && st.Code() == codes.Unimplemented && st.Message() == "custom policy denied"
				})
				t.Cleanup(func() { SetOutboundPolicyErrorMatcher(nil) })
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.setup != nil {
				tc.setup()
			}
			for locale, wantMsg := range map[string]string{
				i18n.LocaleZH: "当前功能不可用",
				i18n.LocaleEN: "This feature is currently unavailable",
			} {
				reportedType, reportedErr = "", nil
				w := httptest.NewRecorder()
				ResultResponse(i18n.WithLocale(t.Context(), locale), w, nil, tc.rawErr)
				var got Response[any]
				if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
					t.Fatal(err)
				}
				if got.Success || got.Code != xerr.ServiceUnavailable || got.Msg != wantMsg {
					t.Fatalf("locale %s 应返回 503 安全提示，实际为 %+v", locale, got)
				}
				if reportedType != "rpc_outbound_policy_denied" || reportedErr == nil {
					t.Fatalf("locale %s 应上报 rpc_outbound_policy_denied 异常，实际 type=%q err=%v", locale, reportedType, reportedErr)
				}
			}
		})
	}
}

// TestResultResponse_ErrorDeduplicationAndBizCodeRecorder 验证跨层错误消重策略与无 Body 解析的 biz_code 回填。
func TestResultResponse_ErrorDeduplicationAndBizCodeRecorder(t *testing.T) {
	cap := logger.CaptureForTest(t)

	var reportedTypes []string
	SetServerErrorReporter(func(_ context.Context, errType string, _ error) {
		reportedTypes = append(reportedTypes, errType)
	})
	t.Cleanup(func() { SetServerErrorReporter(nil) })

	recordCtx := func(base context.Context) (context.Context, *int) {
		var code int
		return WithBizCodeRecorder(base, func(c int) { code = c }), &code
	}

	// 1. 业务错误：不打印 ERROR、不上报异常管线、记录 biz_code
	cap.Reset()
	reportedTypes = nil
	ctx, bizCode := recordCtx(t.Context())
	ResultResponse(ctx, httptest.NewRecorder(), nil, xerr.NewCodeError(xerr.RequestParamError, "参数无效"))
	require.Equal(t, 0, cap.Len())
	require.Empty(t, reportedTypes)
	require.Equal(t, xerr.RequestParamError, *bizCode)

	// 2. 下游 gRPC Internal 错误：不再重复打印 ERROR（防跨层放大），仍上报异常管线并脱敏返回 500
	cap.Reset()
	reportedTypes = nil
	ctx, bizCode = recordCtx(t.Context())
	ResultResponse(ctx, httptest.NewRecorder(), nil, status.Error(codes.Internal, "downstream panic detail"))
	require.Equal(t, 0, cap.Len(), "下游 gRPC Internal 错误不应在 ResultResponse 重复输出 ERROR")
	require.Equal(t, []string{"grpc_Internal"}, reportedTypes)
	require.Equal(t, xerr.ServerCommonError, *bizCode)

	// 3. 出站策略缺失：输出 1 条结构化 ERROR 并上报异常管线
	cap.Reset()
	reportedTypes = nil
	ctx, bizCode = recordCtx(t.Context())
	ResultResponse(ctx, httptest.NewRecorder(), nil, testOutboundPolicyError{})
	require.Equal(t, 1, cap.Len())
	entry := cap.Last()
	require.Equal(t, "ERROR", entry[logger.FieldLevel])
	require.Equal(t, "http.response", entry[logger.FieldComponent])
	require.Equal(t, "http.response.outbound_policy_denied", entry[logger.FieldEvent])
	require.Equal(t, []string{"rpc_outbound_policy_denied"}, reportedTypes)
	require.Equal(t, xerr.ServiceUnavailable, *bizCode)

	// 4. 网关本地未知非 gRPC 内部错误：输出 1 条结构化 ERROR 并上报异常管线
	cap.Reset()
	reportedTypes = nil
	ctx, bizCode = recordCtx(t.Context())
	ResultResponse(ctx, httptest.NewRecorder(), nil, errors.New("unexpected local failure"))
	require.Equal(t, 1, cap.Len())
	entry = cap.Last()
	require.Equal(t, "ERROR", entry[logger.FieldLevel])
	require.Equal(t, "http.response", entry[logger.FieldComponent])
	require.Equal(t, "http.response.internal_error", entry[logger.FieldEvent])
	require.Equal(t, []string{"internal_error"}, reportedTypes)
	require.Equal(t, xerr.ServerCommonError, *bizCode)

	// 5. OkJson / FailJsonWithStatus 同样正确回填 biz_code
	ctx, bizCode = recordCtx(t.Context())
	OkJson(ctx, httptest.NewRecorder(), "ok")
	require.Equal(t, xerr.OK, *bizCode)

	ctx, bizCode = recordCtx(t.Context())
	FailJsonWithStatus(ctx, httptest.NewRecorder(), http.StatusTooManyRequests, http.StatusTooManyRequests, "限流")
	require.Equal(t, http.StatusTooManyRequests, *bizCode)
}
