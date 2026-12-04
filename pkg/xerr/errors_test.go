// Package xerr 验证统一业务错误码与 gRPC 编解码行为。
package xerr

import (
	"errors"
	"strings"
	"testing"

	"github.com/go-blade/pkg/i18n"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestLocalizedMessages 验证中英文错误码字典覆盖一致，以及标准和自定义文案的行为。
func TestLocalizedMessages(t *testing.T) {
	english := i18n.WithLocale(t.Context(), "en-GB")
	if len(codeMsgMap) != len(codeMsgMapEN) {
		t.Fatalf("Chinese entries = %d, English entries = %d", len(codeMsgMap), len(codeMsgMapEN))
	}
	for code, zh := range codeMsgMap {
		en := codeMsgMapEN[code]
		if strings.TrimSpace(en) == "" || en == zh {
			t.Errorf("code %d has no English translation", code)
		}
		standard := NewCode(code)
		if standard.GetMsg() != zh || LocalizeErrMsg(english, code, standard.GetMsg()) != en {
			t.Errorf("code %d did not preserve the Chinese message and translate it to English", code)
		}
		if MapErrMsgLocale("ja", code) != zh || MapErrMsgCtx(t.Context(), code) != zh {
			t.Errorf("code %d did not fall back to Chinese", code)
		}
	}
	if got := MapErrMsgCtx(english, -1); got != "Something went wrong. Please try again later." {
		t.Errorf("unexpected English fallback: %q", got)
	}
	custom := NewCodeError(RequestParamError, "自定义提示")
	if got := LocalizeErrMsg(english, custom.Code, custom.Msg); got != custom.Msg {
		t.Errorf("custom message changed to %q", got)
	}
}

func TestCodeError(t *testing.T) {
	err := NewCodeError(UserNotFound, MapErrMsg(UserNotFound))
	if err.GetCode() != UserNotFound {
		t.Fatalf("expected code %d, got %d", UserNotFound, err.GetCode())
	}
	if err.GetMsg() != "用户不存在" {
		t.Fatalf("expected msg 用户不存在, got %s", err.GetMsg())
	}
	if err.Error() == "" {
		t.Fatal("expected non-empty Error() string")
	}

	commonErr := NewErrMsg("数据库连接超时")
	if commonErr.GetCode() != ServerCommonError {
		t.Fatalf("expected %d, got %d", ServerCommonError, commonErr.GetCode())
	}
	if MapErrMsg(999999) == "" {
		t.Fatal("expected fallback message for unknown code")
	}
}

func TestToGrpcError_And_ParseGrpcBizError(t *testing.T) {
	if ToGrpcError(nil) != nil {
		t.Fatal("expected nil for nil error")
	}

	// 1. 业务错误双向无损编解码
	cases := []struct {
		bizCode      int
		expectedGrpc codes.Code
	}{
		{OK, codes.OK},
		{RequestParamError, codes.InvalidArgument},
		{TooManyRequests, codes.ResourceExhausted},
		{CaptchaError, codes.InvalidArgument},
		{Unauthorized, codes.Unauthenticated},
		{TokenExpired, codes.Unauthenticated},
		{TokenInvalid, codes.Unauthenticated},
		{PasswordError, codes.Unauthenticated},
		{Forbidden, codes.PermissionDenied},
		{TenantNotFound, codes.PermissionDenied},
		{NotFound, codes.NotFound},
		{UserNotFound, codes.NotFound},
		{DataNotExist, codes.NotFound},
		{DataAlreadyExist, codes.AlreadyExists},
		{ServiceUnavailable, codes.Unavailable},
		{PromptNotFound, codes.NotFound},
		{PromptCodeDuplicate, codes.AlreadyExists},
		{PromptConflict, codes.Aborted},
		{PromptTemplateInvalid, codes.InvalidArgument},
		{PromptSystemPolicyForbidden, codes.PermissionDenied},
		{TagCategoryNotFound, codes.NotFound},
		{TagCategoryCodeDuplicate, codes.AlreadyExists},
		{TagConflict, codes.Aborted},
		{TagCycleDetected, codes.InvalidArgument},
		{SettingsInvalidData, codes.DataLoss},
		{SettingsConflict, codes.Aborted},
		{SettingsUnavailable, codes.Unavailable},
		{VPNOperatorGrantDisabled, codes.FailedPrecondition},
		{VPNSubscriptionLinkDisabled, codes.FailedPrecondition},
		{VPNAccountManualWriteDisabled, codes.FailedPrecondition},
	}

	for _, tc := range cases {
		orig := NewCodeError(tc.bizCode, MapErrMsg(tc.bizCode))
		grpcErr := ToGrpcError(orig)
		st, ok := status.FromError(grpcErr)
		if !ok || st.Code() != tc.expectedGrpc {
			t.Fatalf("code %d expected grpc %v, got %v", tc.bizCode, tc.expectedGrpc, st.Code())
		}
		if tc.bizCode != ServerCommonError && tc.bizCode != OK {
			parsedCode, parsedMsg, ok := ParseGrpcBizError(st.Message())
			if !ok || parsedCode != tc.bizCode || parsedMsg != orig.GetMsg() {
				t.Fatalf("ParseGrpcBizError mismatch for %d: ok=%v code=%d msg=%s", tc.bizCode, ok, parsedCode, parsedMsg)
			}
		}
	}

	// 2. 500 错误与未知错误转换为 Internal 且不带 BIZ_ERR 前缀
	sysGrpc := ToGrpcError(NewErrMsg("internal sql panic"))
	stSys, _ := status.FromError(sysGrpc)
	if stSys.Code() != codes.Internal {
		t.Fatalf("expected Internal, got %v", stSys.Code())
	}
	if _, _, ok := ParseGrpcBizError(stSys.Message()); ok {
		t.Fatal("500 internal error should not be parsed as biz error")
	}

	rawGrpc := ToGrpcError(errors.New("raw system error"))
	stRaw, _ := status.FromError(rawGrpc)
	if stRaw.Code() != codes.Internal {
		t.Fatalf("expected Internal for raw error, got %v", stRaw.Code())
	}
}
