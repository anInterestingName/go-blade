// Package xerr 验证商城全部业务码能被RPC无损还原。
package xerr

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"testing"
)

// TestCommerceGRPCMapping 验证商城业务码不会误落Internal。
func TestCommerceGRPCMapping(t *testing.T) {
	for code := CommerceUnavailable; code <= CommerceRefundAlreadyHandled; code++ {
		message := MapErrMsg(code)
		if message == "" || message == MapErrMsg(-1) {
			t.Fatalf("业务码 %d 缺少安全文案", code)
		}
		err := ToGrpcError(NewCodeError(code, message))
		if status.Code(err) == codes.Internal {
			t.Fatalf("unmapped %d", code)
		}
		got, msg, ok := ParseGrpcBizError(status.Convert(err).Message())
		if !ok || got != code || msg != message {
			t.Fatal("business error roundtrip")
		}
	}
}
