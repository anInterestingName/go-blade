// Package xerr 验证商城全部业务码能被RPC无损还原。
package xerr

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestCommerceGRPCMapping 验证商城业务码不会误落Internal，且中英文安全文案对称覆盖。
func TestCommerceGRPCMapping(t *testing.T) {
	for code := CommerceUnavailable; code <= CommerceVPNCancelTooLate; code++ {
		message := MapErrMsg(code)
		if message == "" || message == MapErrMsg(-1) {
			t.Fatalf("业务码 %d 缺少中文安全文案", code)
		}
		en := MapErrMsgLocale("en", code)
		if en == "" || en == MapErrMsgLocale("en", -1) || en == message {
			t.Fatalf("业务码 %d 缺少英文安全文案", code)
		}
		err := ToGrpcError(NewCodeError(code, message))
		if status.Code(err) == codes.Internal {
			t.Fatalf("unmapped %d", code)
		}
		got, msg, ok := ParseGrpcBizError(status.Convert(err).Message())
		if !ok || got != code || msg != message {
			t.Fatalf("business error roundtrip failed for %d", code)
		}
	}

	promoExpectedGrpc := map[int]codes.Code{
		CommercePromoUnavailable:           codes.FailedPrecondition,
		CommercePromoInvalid:               codes.InvalidArgument,
		CommercePromoIneligible:            codes.FailedPrecondition,
		CommercePromoExhausted:             codes.FailedPrecondition,
		CommercePromoReserveLimit:          codes.FailedPrecondition,
		CommercePromoRateLimited:           codes.ResourceExhausted,
		CommerceRefundDisabled:             codes.FailedPrecondition,
		CommerceUserRefundDisabled:         codes.FailedPrecondition,
		CommerceRefundWindowExpired:        codes.FailedPrecondition,
		CommerceRefundLimitReached:         codes.FailedPrecondition,
		CommerceRefundAlreadyHandled:       codes.Aborted,
		CommerceDirectPayUnavailable:       codes.FailedPrecondition,
		CommerceBalanceSufficient:          codes.InvalidArgument,
		CommerceDirectPayAmountInvalid:     codes.InvalidArgument,
		CommerceDirectOrderRefundBlocked:   codes.FailedPrecondition,
		CommerceBalancePayDisabled:         codes.FailedPrecondition,
		CommerceComboPayDisabled:           codes.FailedPrecondition,
		CommerceUpgradeQuoteExpired:        codes.FailedPrecondition,
		CommerceUpgradeCreditRefundBlocked: codes.FailedPrecondition,
		CommerceVPNPendingRenewalsRequired: codes.FailedPrecondition,
		CommerceVPNDowngradePending:        codes.FailedPrecondition,
		CommerceVPNLIFORequired:            codes.FailedPrecondition,
		CommerceVPNCancelDowngradeFirst:    codes.FailedPrecondition,
		CommerceVPNCancelTooLate:           codes.FailedPrecondition,
	}
	for code, want := range promoExpectedGrpc {
		if got := status.Code(ToGrpcError(NewCode(code))); got != want {
			t.Fatalf("promo code %d expected grpc %v, got %v", code, want, got)
		}
	}
}
