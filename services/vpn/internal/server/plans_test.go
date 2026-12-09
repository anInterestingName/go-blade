package server

import (
	"testing"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestValidatePlanTerms 验证历史资源池兼容和独立发布的权益边界。
func TestValidatePlanTerms(t *testing.T) {
	for _, test := range []struct {
		name, pool string
		days       int32
		quota      int64
		tier       int32
		want       codes.Code
	}{
		{"  HK 套餐  ", "hk", 3650, 9223372036854775807, 1000000, codes.OK},
		{"  HK 套餐  ", "", 30, 1, 0, codes.OK},
		{"套餐", "other-pool", 30, 1, 10, codes.InvalidArgument},
		{"套餐", "hk", 3651, 1, 10, codes.InvalidArgument},
		{"套餐", "hk", 0, 1, 10, codes.InvalidArgument},
		{"套餐", "hk", 30, 0, 10, codes.InvalidArgument},
		{"套餐", "hk", 30, 1, -1, codes.InvalidArgument},
		{"套餐", "hk", 30, 1, 1000001, codes.InvalidArgument},
		{"  ", "hk", 30, 1, 10, codes.InvalidArgument},
		{"套餐\n换行", "hk", 30, 1, 10, codes.InvalidArgument},
	} {
		terms, err := validatePlanTerms(&v1.PlanTerms{Name: test.name, PoolKey: test.pool, DurationDays: test.days, QuotaBytes: test.quota, Tier: test.tier})
		if status.Code(err) != test.want {
			t.Errorf("名称 %q，资源池 %q，期限 %d，流量 %d，等级 %d：%v", test.name, test.pool, test.days, test.quota, test.tier, err)
		}
		if test.want == codes.OK && terms.Name != "HK 套餐" {
			t.Errorf("套餐名称为 %q", terms.Name)
		}
		if test.want == codes.OK && terms.PoolKey != test.pool {
			t.Errorf("兼容字段发生变化：%q", terms.PoolKey)
		}
		if test.want == codes.OK && terms.Tier != test.tier {
			t.Errorf("套餐等级发生变化：%d", terms.Tier)
		}
	}
}
