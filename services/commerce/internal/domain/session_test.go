// Package domain 验证请求号、十进制精度与安全错误边界。
package domain

import (
	"errors"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/xerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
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

// TestLockAndLockShareClauses 验证 Lock 注入 UPDATE 行锁而 LockShare 注入 SHARE 行锁，且两者均兼容 SQLite 方言。
func TestLockAndLockShareClauses(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	var row struct{ ID int64 }

	updateStmt := Lock(db.Table("blade_commerce_sku").Where("id = ?", 1)).Take(&row).Statement
	updateClause, ok := updateStmt.Clauses["FOR"].Expression.(clause.Locking)
	if !ok || updateClause.Strength != "UPDATE" {
		t.Fatalf("expected FOR UPDATE locking clause, got %+v", updateStmt.Clauses["FOR"])
	}

	shareStmt := LockShare(db.Table("blade_commerce_sku").Where("id = ?", 1)).Take(&row).Statement
	shareClause, ok := shareStmt.Clauses["FOR"].Expression.(clause.Locking)
	if !ok || shareClause.Strength != "SHARE" {
		t.Fatalf("expected FOR SHARE locking clause, got %+v", shareStmt.Clauses["FOR"])
	}
}
