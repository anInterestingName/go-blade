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
		{SettingDocNotFound, codes.NotFound},
		{SettingDocInvalid, codes.InvalidArgument},
		{SettingDocConflict, codes.Aborted},
		{AuthRegisterDisabled, codes.FailedPrecondition},
		{AuthPasswordResetDisabled, codes.FailedPrecondition},
		{AuthRememberLoginDisabled, codes.FailedPrecondition},
		{MailUnavailable, codes.FailedPrecondition},
		{MailChannelNotFound, codes.NotFound},
		{MailChannelConflict, codes.Aborted},
		{MailChannelDeleteForbidden, codes.FailedPrecondition},
		{MailCredentialRequired, codes.InvalidArgument},
		{MailKeyringUnavailable, codes.Unavailable},
		{MailSSRFBlocked, codes.InvalidArgument},
		{MailTemplateNotFound, codes.NotFound},
		{MailTemplateInvalid, codes.InvalidArgument},
		{MailTemplateConflict, codes.Aborted},
		{MailHeaderInjection, codes.InvalidArgument},
		{MailTestRateLimited, codes.ResourceExhausted},
		{MailDeliveryFailed, codes.Unavailable},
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

// TestMailGRPCMapping 验证邮件中心全部业务码 48401..48413 均有中英文安全文案且可经 gRPC 无损还原。
func TestMailGRPCMapping(t *testing.T) {
	if MailUnavailable != 48401 || MailDeliveryFailed != 48413 {
		t.Fatalf("mail error code range mismatch: [%d..%d]", MailUnavailable, MailDeliveryFailed)
	}
	for code := MailUnavailable; code <= MailDeliveryFailed; code++ {
		zh := MapErrMsg(code)
		if zh == "" || zh == MapErrMsg(-1) {
			t.Fatalf("邮件业务码 %d 缺少中文安全文案", code)
		}
		en := MapErrMsgLocale("en", code)
		if en == "" || en == MapErrMsgLocale("en", -1) || en == zh {
			t.Fatalf("邮件业务码 %d 缺少英文安全文案", code)
		}
		grpcErr := ToGrpcError(NewCodeError(code, zh))
		if status.Code(grpcErr) == codes.Internal {
			t.Fatalf("邮件业务码 %d 未映射 gRPC 状态码", code)
		}
		gotCode, gotMsg, ok := ParseGrpcBizError(status.Convert(grpcErr).Message())
		if !ok || gotCode != code || gotMsg != zh {
			t.Fatalf("邮件业务码 %d gRPC 编解码还原失败: ok=%v code=%d msg=%q", code, ok, gotCode, gotMsg)
		}
	}
}

// TestSettingsGRPCMapping 验证运行时设置与认证门控业务码 48301..48312 均有中英文安全文案且可经 gRPC 无损还原。
func TestSettingsGRPCMapping(t *testing.T) {
	if SettingsInvalidData != 48301 || AuthRememberLoginDisabled != 48312 {
		t.Fatalf("settings error code range mismatch: [%d..%d]", SettingsInvalidData, AuthRememberLoginDisabled)
	}
	for code := SettingsInvalidData; code <= AuthRememberLoginDisabled; code++ {
		zh := MapErrMsg(code)
		if zh == "" || zh == MapErrMsg(-1) {
			t.Fatalf("设置业务码 %d 缺少中文安全文案", code)
		}
		en := MapErrMsgLocale("en", code)
		if en == "" || en == MapErrMsgLocale("en", -1) || en == zh {
			t.Fatalf("设置业务码 %d 缺少英文安全文案", code)
		}
		grpcErr := ToGrpcError(NewCodeError(code, zh))
		if status.Code(grpcErr) == codes.Internal {
			t.Fatalf("设置业务码 %d 未映射 gRPC 状态码", code)
		}
		gotCode, gotMsg, ok := ParseGrpcBizError(status.Convert(grpcErr).Message())
		if !ok || gotCode != code || gotMsg != zh {
			t.Fatalf("设置业务码 %d gRPC 编解码还原失败: ok=%v code=%d msg=%q", code, ok, gotCode, gotMsg)
		}
	}
}

// TestResourceGRPCMapping 验证资源域业务码 48501..48510 均有中英文安全文案且可经 gRPC 无损还原。
func TestResourceGRPCMapping(t *testing.T) {
	if ResourceUploadSessionNotFound != 48501 || ResourcePublicEndpointInvalid != 48510 {
		t.Fatalf("resource error code range mismatch: [%d..%d]", ResourceUploadSessionNotFound, ResourcePublicEndpointInvalid)
	}
	for code := ResourceUploadSessionNotFound; code <= ResourcePublicEndpointInvalid; code++ {
		zh := MapErrMsg(code)
		if zh == "" || zh == MapErrMsg(-1) {
			t.Fatalf("资源业务码 %d 缺少中文安全文案", code)
		}
		en := MapErrMsgLocale("en", code)
		if en == "" || en == MapErrMsgLocale("en", -1) || en == zh {
			t.Fatalf("资源业务码 %d 缺少英文安全文案", code)
		}
		grpcErr := ToGrpcError(NewCodeError(code, zh))
		if status.Code(grpcErr) == codes.Internal {
			t.Fatalf("资源业务码 %d 未映射 gRPC 状态码", code)
		}
		gotCode, gotMsg, ok := ParseGrpcBizError(status.Convert(grpcErr).Message())
		if !ok || gotCode != code || gotMsg != zh {
			t.Fatalf("资源业务码 %d gRPC 编解码还原失败: ok=%v code=%d msg=%q", code, ok, gotCode, gotMsg)
		}
	}
}

// TestVPNLifecycleAndCommerceFrozenGRPCMapping 验证 48246..48247 与 48601..48604 无错误码冲突、具备双语默认文案且准确映射 gRPC 状态码。
func TestVPNLifecycleAndCommerceFrozenGRPCMapping(t *testing.T) {
	cases := []struct {
		code     int
		wantNum  int
		wantGRPC codes.Code
	}{
		{CommerceVPNAccountFrozen, 48246, codes.FailedPrecondition},
		{CommerceVPNAccountDeleted, 48247, codes.FailedPrecondition},
		{VPNAccountFrozen, 48601, codes.FailedPrecondition},
		{VPNAccountDeleteBlocked, 48602, codes.FailedPrecondition},
		{VPNLinkRevokeRateLimited, 48603, codes.ResourceExhausted},
		{VPNAccountDeleteConfirmationRequired, 48604, codes.FailedPrecondition},
	}

	seen := make(map[int]struct{}, len(cases))
	for _, tc := range cases {
		if tc.code != tc.wantNum {
			t.Fatalf("错误码数值不匹配: got %d want %d", tc.code, tc.wantNum)
		}
		if _, dup := seen[tc.code]; dup {
			t.Fatalf("重复错误码: %d", tc.code)
		}
		seen[tc.code] = struct{}{}

		zh := MapErrMsg(tc.code)
		if zh == "" || zh == MapErrMsg(-1) {
			t.Fatalf("业务码 %d 缺少中文默认文案", tc.code)
		}
		en := MapErrMsgLocale("en", tc.code)
		if en == "" || en == MapErrMsgLocale("en", -1) || en == zh {
			t.Fatalf("业务码 %d 缺少英文默认文案", tc.code)
		}

		grpcErr := ToGrpcError(NewCodeError(tc.code, zh))
		if got := status.Code(grpcErr); got != tc.wantGRPC {
			t.Fatalf("业务码 %d gRPC 状态码不匹配: got %v want %v", tc.code, got, tc.wantGRPC)
		}
		gotCode, gotMsg, ok := ParseGrpcBizError(status.Convert(grpcErr).Message())
		if !ok || gotCode != tc.code || gotMsg != zh {
			t.Fatalf("业务码 %d gRPC 编解码还原失败: ok=%v code=%d msg=%q", tc.code, ok, gotCode, gotMsg)
		}
	}
}

// TestNotificationGRPCMapping 验证通知中台业务码 48701..48714 无冲突、具备中英文默认文案且准确映射 gRPC 状态码。
func TestNotificationGRPCMapping(t *testing.T) {
	cases := []struct {
		code     int
		wantNum  int
		wantGRPC codes.Code
	}{
		{NotifEventUnsupported, 48701, codes.InvalidArgument},
		{NotifIdempotencyConflict, 48702, codes.Aborted},
		{NotifAudienceEmpty, 48703, codes.InvalidArgument},
		{NotifTemplateNotFound, 48704, codes.NotFound},
		{NotifTemplateInvalid, 48705, codes.InvalidArgument},
		{NotifTemplateConflict, 48706, codes.Aborted},
		{NotifWebhookNotFound, 48707, codes.NotFound},
		{NotifWebhookConflict, 48708, codes.Aborted},
		{NotifWebhookSSRFBlocked, 48709, codes.InvalidArgument},
		{NotifWebhookKeyringUnavailable, 48710, codes.Unavailable},
		{NotifWebhookTestFailed, 48711, codes.Unavailable},
		{NotifDeliveryNotFound, 48712, codes.NotFound},
		{NotifDeliveryReplayInvalid, 48713, codes.FailedPrecondition},
		{NotifQuietHoursInvalid, 48714, codes.InvalidArgument},
	}

	seen := make(map[int]struct{}, len(cases))
	for _, tc := range cases {
		if tc.code != tc.wantNum {
			t.Fatalf("通知错误码数值不匹配: got %d want %d", tc.code, tc.wantNum)
		}
		if _, dup := seen[tc.code]; dup {
			t.Fatalf("重复通知错误码: %d", tc.code)
		}
		seen[tc.code] = struct{}{}

		zh := MapErrMsg(tc.code)
		if zh == "" || zh == MapErrMsg(-1) {
			t.Fatalf("通知业务码 %d 缺少中文默认文案", tc.code)
		}
		en := MapErrMsgLocale("en", tc.code)
		if en == "" || en == MapErrMsgLocale("en", -1) || en == zh {
			t.Fatalf("通知业务码 %d 缺少英文默认文案", tc.code)
		}

		grpcErr := ToGrpcError(NewCodeError(tc.code, zh))
		if got := status.Code(grpcErr); got != tc.wantGRPC {
			t.Fatalf("通知业务码 %d gRPC 状态码不匹配: got %v want %v", tc.code, got, tc.wantGRPC)
		}
		gotCode, gotMsg, ok := ParseGrpcBizError(status.Convert(grpcErr).Message())
		if !ok || gotCode != tc.code || gotMsg != zh {
			t.Fatalf("通知业务码 %d gRPC 编解码还原失败: ok=%v code=%d msg=%q", tc.code, ok, gotCode, gotMsg)
		}
	}
}
