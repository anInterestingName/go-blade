// Package domain 验证请求号、十进制精度与安全错误边界。
package domain

import (
	"errors"
	"github.com/go-blade/pkg/xerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"testing"
)

// TestDecimalAndRequestValidation 验证int64边界和请求号格式。
func TestDecimalAndRequestValidation(t *testing.T) {
	for _, raw := range []string{"0", "01", "+1", "-1", "1e3", "9223372036854775808"} {
		if _, e := ParsePositive(raw); e == nil {
			t.Fatal(raw)
		}
	}
	if _, e := ParsePositive("9223372036854775807"); e != nil {
		t.Fatal(e)
	}
	for _, raw := range []string{"short", "with spaces_000001", "汉字00000000000000000"} {
		if RequestID(raw) == nil {
			t.Fatal("bad request id")
		}
	}
	if RequestID("valid_request_0001") != nil {
		t.Fatal("valid request id")
	}
	if _, _, e := Page(2147483647, 100); e == nil {
		t.Fatal("offset overflow")
	}
	e := PublicError(errors.New("synthetic-secret-do-not-expose"))
	if status.Code(e) != codes.Internal || status.Convert(e).Message() == "synthetic-secret-do-not-expose" {
		t.Fatal("unsafe error")
	}
	if status.Code(PublicError(Fail(xerr.CommercePointsInsufficient))) != codes.FailedPrecondition {
		t.Fatal("business grpc mapping")
	}
}
