// Package test 验证全仓 Protobuf gRPC 方法均被 deploy/rpc/policies.json 正确覆盖。
package test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type deployRPCPolicyRule struct {
	Target   string   `json:"target"`
	Methods  []string `json:"methods"`
	Scope    string   `json:"scope"`
	Callers  []string `json:"callers"`
	Identity string   `json:"identity"`
}

func resolvePolicyRule(rules []deployRPCPolicyRule, target, method, caller string) (deployRPCPolicyRule, bool) {
	var fallback deployRPCPolicyRule
	var foundFallback, exactMethod bool
	for _, r := range rules {
		if r.Target != target {
			continue
		}
		allowed := slices.Contains(r.Callers, caller)
		for _, pattern := range r.Methods {
			if pattern == method {
				if allowed {
					return r, true
				}
				exactMethod = true
			}
			if !foundFallback && allowed && strings.HasSuffix(pattern, "/*") && strings.HasPrefix(method, strings.TrimSuffix(pattern, "*")) {
				fallback, foundFallback = r, true
			}
		}
	}
	return fallback, foundFallback && !exactMethod
}

// TestDeployRPCPolicies_CoverAllProtoMethodsAndPaymentBoundaries 验证全部 Proto 方法均被 deploy/rpc/policies.json 覆盖且无陈旧方法，并锁定支付回调与用户态边界。
func TestDeployRPCPolicies_CoverAllProtoMethodsAndPaymentBoundaries(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "deploy", "rpc", "policies.json"))
	require.NoError(t, err)

	var rules []deployRPCPolicyRule
	require.NoError(t, json.Unmarshal(raw, &rules))
	require.NotEmpty(t, rules)

	files := []protoreflect.FileDescriptor{
		aiv1.File_api_proto_ai_v1_ai_proto,
		authv1.File_api_proto_auth_v1_auth_proto,
		commercev1.File_api_proto_commerce_v1_commerce_proto,
		commercev1.File_api_proto_commerce_v1_payment_proto,
		commercev1.File_api_proto_commerce_v1_promo_proto,
		deskv1.File_api_proto_desk_v1_desk_proto,
		fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
		reportv1.File_api_proto_report_v1_report_proto,
		resourcev1.File_api_proto_resource_v1_resource_proto,
		settingsv1.File_api_proto_settings_v1_settings_proto,
		systemv1.File_api_proto_system_v1_system_proto,
		vpnv1.File_api_proto_vpn_v1_vpn_proto,
	}

	protoMethods := make(map[string]bool)
	for _, file := range files {
		services := file.Services()
		for i := 0; i < services.Len(); i++ {
			svc := services.Get(i)
			methods := svc.Methods()
			for j := 0; j < methods.Len(); j++ {
				fullMethod := "/" + string(svc.FullName()) + "/" + string(methods.Get(j).Name())
				protoMethods[fullMethod] = true
			}
		}
	}
	require.NotEmpty(t, protoMethods)

	// 1. 每个 Proto 方法必须命中至少一条有效策略规则。
	for method := range protoMethods {
		matched := false
		for _, r := range rules {
			for _, pat := range r.Methods {
				if pat == method || (strings.HasSuffix(pat, "/*") && strings.HasPrefix(method, strings.TrimSuffix(pat, "*"))) {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
		require.True(t, matched, "Proto 方法缺失 deploy/rpc/policies.json 授权规则: %s", method)
	}

	// 2. 策略中声明的精确方法必须真实存在于 Proto 描述符中，防止拼写错误或僵尸规则。
	for _, r := range rules {
		for _, pat := range r.Methods {
			if strings.HasSuffix(pat, "/*") {
				continue
			}
			require.True(t, protoMethods[pat], "deploy/rpc/policies.json 包含不存在的精确方法: %s", pat)
		}
	}

	// 3. 锁定 CommercePaymentService 边界：NotifyPayment 为 machine，其余全部为 user（含 SaveCustomRechargePolicy 与 TestPaymentMerchant）。
	paymentSvc := commercev1.File_api_proto_commerce_v1_payment_proto.Services().ByName("CommercePaymentService")
	require.NotNil(t, paymentSvc)
	for i := 0; i < paymentSvc.Methods().Len(); i++ {
		fullMethod := "/" + string(paymentSvc.FullName()) + "/" + string(paymentSvc.Methods().Get(i).Name())
		rule, ok := resolvePolicyRule(rules, "commerce", fullMethod, "gateway")
		require.True(t, ok, "gateway 缺少对 %s 的授权规则", fullMethod)
		require.Equal(t, "blade.rpc.commerce.access", rule.Scope)
		if fullMethod == commercev1.CommercePaymentService_NotifyPayment_FullMethodName {
			require.Equal(t, "machine", rule.Identity, "NotifyPayment 必须保持 machine 身份边界")
		} else {
			require.Equal(t, "user", rule.Identity, "%s 必须要求 user 委托身份", fullMethod)
		}
	}

	// 4. 锁定 CommercePromoService 边界：全部 12 个 RPC 必须由 gateway 以 user 委托身份调用。
	promoSvc := commercev1.File_api_proto_commerce_v1_promo_proto.Services().ByName("CommercePromoService")
	require.NotNil(t, promoSvc)
	require.Equal(t, 12, promoSvc.Methods().Len())
	for i := 0; i < promoSvc.Methods().Len(); i++ {
		fullMethod := "/" + string(promoSvc.FullName()) + "/" + string(promoSvc.Methods().Get(i).Name())
		rule, ok := resolvePolicyRule(rules, "commerce", fullMethod, "gateway")
		require.True(t, ok, "gateway 缺少对 %s 的授权规则", fullMethod)
		require.Equal(t, "blade.rpc.commerce.access", rule.Scope)
		require.Equal(t, "user", rule.Identity, "%s 必须要求 user 委托身份", fullMethod)
	}
}
