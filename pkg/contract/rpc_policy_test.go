package contract_test

import (
	"slices"
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/stretchr/testify/require"
)

// resolvePolicyForTest 与 pkg/rpc machineSecurity.rule 保持完全一致的匹配语义。
func resolvePolicyForTest(rules []contract.PolicyRule, target, method, caller string) (contract.PolicyRule, bool) {
	var fallback contract.PolicyRule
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

func basePublicAuth() *bladev1.AuthPolicy {
	return &bladev1.AuthPolicy{
		Access:     bladev1.AccessLevel_PUBLIC,
		TenantMode: bladev1.TenantMode_OPTIONAL,
	}
}

func basePermAuth(code string) *bladev1.AuthPolicy {
	return &bladev1.AuthPolicy{
		Access:      bladev1.AccessLevel_PERMISSION,
		Permissions: []string{code},
		TenantMode:  bladev1.TenantMode_REQUIRED,
	}
}

func TestCompileRPCPolicies_GatewayExposedWildcardAndExceptions(t *testing.T) {
	fb := newTestFile("commerce/v1/payment.proto", "commerce.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addService(
		"CommercePaymentService",
		&bladev1.ServiceOptions{
			LogicalService:     "commerce",
			DefaultRpcScope:    "blade.rpc.commerce.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
		},
		methodProto("GetPaymentSettings", ".commerce.v1.EmptyReq", ".commerce.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-commerce/payment/settings", RequestMode: bladev1.RequestMode_QUERY},
			Auth: basePermAuth("commerce_payment_view"),
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_INHERIT},
		}),
		methodProto("CreateOrder", ".commerce.v1.EmptyReq", ".commerce.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "POST", Path: "/blade-commerce/payment/order", RequestMode: bladev1.RequestMode_JSON_STRICT},
			Auth: basePermAuth("commerce_payment_create"),
		}),
		methodProto("NotifyPayment", ".commerce.v1.EmptyReq", ".commerce.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "POST", Path: "/blade-commerce/payment/notify", RequestMode: bladev1.RequestMode_JSON_STRICT},
			Auth: basePublicAuth(),
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)
	require.Len(t, rules, 2)

	// 精确例外规则必须严格排在 /* 通配规则之前。
	require.Equal(t, contract.PolicyRule{
		Target:   "commerce",
		Methods:  []string{"/commerce.v1.CommercePaymentService/NotifyPayment"},
		Scope:    "blade.rpc.commerce.access",
		Callers:  []string{"gateway"},
		Identity: "machine",
	}, rules[0])
	require.Equal(t, contract.PolicyRule{
		Target:   "commerce",
		Methods:  []string{"/commerce.v1.CommercePaymentService/*"},
		Scope:    "blade.rpc.commerce.access",
		Callers:  []string{"gateway"},
		Identity: "user",
	}, rules[1])

	rNotify, ok := resolvePolicyForTest(rules, "commerce", "/commerce.v1.CommercePaymentService/NotifyPayment", "gateway")
	require.True(t, ok)
	require.Equal(t, "machine", rNotify.Identity)

	rGet, ok := resolvePolicyForTest(rules, "commerce", "/commerce.v1.CommercePaymentService/GetPaymentSettings", "gateway")
	require.True(t, ok)
	require.Equal(t, "user", rGet.Identity)
}

func TestCompileRPCPolicies_GatewayExposedPureWildcardWhenNoExceptions(t *testing.T) {
	fb := newTestFile("ai/v1/ai.proto", "ai.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addService(
		"AIService",
		&bladev1.ServiceOptions{
			LogicalService:     "ai",
			DefaultRpcScope:    "blade.rpc.ai.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
		},
		methodProto("Chat", ".ai.v1.EmptyReq", ".ai.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "POST", Path: "/blade-ai/chat", RequestMode: bladev1.RequestMode_JSON_STRICT},
			Auth: basePermAuth("ai_chat"),
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)
	require.Equal(t, []contract.PolicyRule{
		{
			Target:   "ai",
			Methods:  []string{"/ai.v1.AIService/*"},
			Scope:    "blade.rpc.ai.access",
			Callers:  []string{"gateway"},
			Identity: "user",
		},
	}, rules)
}

func TestCompileRPCPolicies_ExactMethodTrapAvoidanceAndInternalOnlyBlocking(t *testing.T) {
	fb := newTestFile("resource/v1/resource.proto", "resource.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addService(
		"ResourceService",
		&bladev1.ServiceOptions{
			LogicalService:     "resource",
			DefaultRpcScope:    "blade.rpc.resource.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
		},
		// 既对外提供 HTTP 路由、又允许内部调用方：必须把 gateway 一并写入精确规则，防止 exactMethod=true 阻断网关。
		methodProto("GetManagedSetting", ".resource.v1.EmptyReq", ".resource.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-resource/setting", RequestMode: bladev1.RequestMode_QUERY},
			Auth: basePermAuth("resource_view"),
			Rpc:  &bladev1.RpcPolicy{Scope: "blade.rpc.resource.manage", Callers: []string{"commerce"}},
		}),
		// 无 HTTP 绑定但显式声明 gateway + internal 调用方。
		methodProto("SharedInternalWithGateway", ".resource.v1.EmptyReq", ".resource.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{},
			Rpc:  &bladev1.RpcPolicy{Scope: "blade.rpc.resource.shared", Callers: []string{"vpn", "gateway"}},
		}),
		// 纯内部 RPC（无 HTTP 且 callers 不含 gateway）：精确规则不放 gateway，利用 exactMethod=true 阻断网关访问。
		methodProto("RegisterCommerceAsset", ".resource.v1.EmptyReq", ".resource.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{},
			Rpc:  &bladev1.RpcPolicy{Scope: "blade.rpc.resource.commerce-assets", Callers: []string{"commerce"}},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)

	// 验证 GetManagedSetting 对 gateway 与 commerce 均放行。
	r1, ok := resolvePolicyForTest(rules, "resource", "/resource.v1.ResourceService/GetManagedSetting", "gateway")
	require.True(t, ok, "gateway 必须能调用 GetManagedSetting")
	require.Equal(t, "blade.rpc.resource.manage", r1.Scope)

	r2, ok := resolvePolicyForTest(rules, "resource", "/resource.v1.ResourceService/GetManagedSetting", "commerce")
	require.True(t, ok)
	require.Equal(t, "blade.rpc.resource.manage", r2.Scope)

	// 验证 SharedInternalWithGateway 对 gateway 与 vpn 放行，对其他未授权方阻断。
	_, ok = resolvePolicyForTest(rules, "resource", "/resource.v1.ResourceService/SharedInternalWithGateway", "gateway")
	require.True(t, ok)
	_, ok = resolvePolicyForTest(rules, "resource", "/resource.v1.ResourceService/SharedInternalWithGateway", "vpn")
	require.True(t, ok)

	// 验证 RegisterCommerceAsset 对 commerce 放行，对 gateway 严格阻断（即使存在 ResourceService/* 通配）。
	_, ok = resolvePolicyForTest(rules, "resource", "/resource.v1.ResourceService/RegisterCommerceAsset", "commerce")
	require.True(t, ok)
	_, ok = resolvePolicyForTest(rules, "resource", "/resource.v1.ResourceService/RegisterCommerceAsset", "gateway")
	require.False(t, ok, "内部专属 RPC 必须阻断 gateway 回落通配")
}

func TestCompileRPCPolicies_NonGatewayExposedStrictWhitelistAndGrouping(t *testing.T) {
	fb := newTestFile("fulfillment/v1/fulfillment.proto", "fulfillment.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addService(
		"FulfillmentService",
		&bladev1.ServiceOptions{
			LogicalService:     "vpn",
			DefaultRpcScope:    "blade.rpc.vpn.fulfillment",
			DefaultRpcIdentity: bladev1.RpcIdentity_MACHINE,
			GatewayExposed:     false,
			BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
		},
		methodProto("SubmitFulfillment", ".fulfillment.v1.EmptyReq", ".fulfillment.v1.EmptyResp", &bladev1.MethodOptions{
			Rpc: &bladev1.RpcPolicy{Callers: []string{"commerce"}},
		}),
		methodProto("GetFulfillment", ".fulfillment.v1.EmptyReq", ".fulfillment.v1.EmptyResp", &bladev1.MethodOptions{
			Rpc: &bladev1.RpcPolicy{Callers: []string{"commerce"}},
		}),
		methodProto("AuditFulfillment", ".fulfillment.v1.EmptyReq", ".fulfillment.v1.EmptyResp", &bladev1.MethodOptions{
			Rpc: &bladev1.RpcPolicy{Callers: []string{"desk", "commerce"}, Identity: bladev1.RpcIdentity_USER},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)
	require.Len(t, rules, 2)
	for _, r := range rules {
		for _, m := range r.Methods {
			require.False(t, strings.HasSuffix(m, "/*"), "gateway_exposed=false 不得产出通配规则")
		}
		require.NotContains(t, r.Callers, "gateway")
	}

	require.Equal(t, []string{"/fulfillment.v1.FulfillmentService/AuditFulfillment"}, rules[0].Methods)
	require.Equal(t, []string{"commerce", "desk"}, rules[0].Callers)
	require.Equal(t, "user", rules[0].Identity)

	require.Equal(t, []string{
		"/fulfillment.v1.FulfillmentService/GetFulfillment",
		"/fulfillment.v1.FulfillmentService/SubmitFulfillment",
	}, rules[1].Methods)
	require.Equal(t, []string{"commerce"}, rules[1].Callers)
	require.Equal(t, "machine", rules[1].Identity)
}

func TestCompileRPCPolicies_FailClosedOnUnspecifiedGatewayDefaultIdentity(t *testing.T) {
	fb := newTestFile("bad/v1/bad.proto", "bad.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addService(
		"BadService",
		&bladev1.ServiceOptions{
			LogicalService:     "bad",
			DefaultRpcScope:    "blade.rpc.bad.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_RPC_IDENTITY_UNSPECIFIED,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
		},
		methodProto("Ping", ".bad.v1.EmptyReq", ".bad.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-bad/ping", RequestMode: bladev1.RequestMode_QUERY},
			Auth: basePublicAuth(),
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_EITHER},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	_, err = reg.CompileRPCPolicies(nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "default_rpc_identity")
}

func TestCompileRPCPolicies_LegacyMergeAndConflictDetection(t *testing.T) {
	fb := newTestFile("commerce/v1/payment.proto", "commerce.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addService(
		"CommercePaymentService",
		&bladev1.ServiceOptions{
			LogicalService:     "commerce",
			DefaultRpcScope:    "blade.rpc.commerce.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
		},
		methodProto("GetPaymentSettings", ".commerce.v1.EmptyReq", ".commerce.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-commerce/payment/settings", RequestMode: bladev1.RequestMode_QUERY},
			Auth: basePermAuth("commerce_payment_view"),
		}),
		methodProto("NotifyPayment", ".commerce.v1.EmptyReq", ".commerce.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "POST", Path: "/blade-commerce/payment/notify", RequestMode: bladev1.RequestMode_JSON_STRICT},
			Auth: basePublicAuth(),
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)
	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	t.Run("ValidNonConflictingLegacyMerges", func(t *testing.T) {
		legacy := []contract.PolicyRule{
			{
				Target:   "ai",
				Methods:  []string{"/ai.v1.AIService/*"},
				Scope:    "blade.rpc.ai.access",
				Callers:  []string{"gateway"},
				Identity: "user",
			},
		}
		merged, err := reg.CompileRPCPolicies(legacy)
		require.NoError(t, err)
		require.Len(t, merged, 3)
		require.Equal(t, "ai", merged[0].Target)
		require.Equal(t, "/commerce.v1.CommercePaymentService/NotifyPayment", merged[1].Methods[0])
		require.Equal(t, "/commerce.v1.CommercePaymentService/*", merged[2].Methods[0])
	})

	t.Run("RejectsExactMethodInsideMigratedServiceWildcard", func(t *testing.T) {
		legacy := []contract.PolicyRule{
			{
				Target:   "commerce",
				Methods:  []string{"/commerce.v1.CommercePaymentService/GetPaymentSettings"},
				Scope:    "blade.rpc.commerce.access",
				Callers:  []string{"gateway"},
				Identity: "user",
			},
		}
		_, err := reg.CompileRPCPolicies(legacy)
		require.Error(t, err)
		require.Contains(t, err.Error(), "legacy conflict")
		require.Contains(t, err.Error(), "GetPaymentSettings")
	})

	t.Run("RejectsExactAndWildcardCollisions", func(t *testing.T) {
		for _, pat := range []string{
			"/commerce.v1.CommercePaymentService/NotifyPayment",
			"/commerce.v1.CommercePaymentService/*",
		} {
			_, err := reg.CompileRPCPolicies([]contract.PolicyRule{{
				Target:   "commerce",
				Methods:  []string{pat},
				Scope:    "blade.rpc.commerce.access",
				Callers:  []string{"gateway"},
				Identity: "user",
			}})
			require.Error(t, err)
			require.Contains(t, err.Error(), "conflict")
		}
	})

	t.Run("RejectsInvalidLegacyRules", func(t *testing.T) {
		badCases := []contract.PolicyRule{
			{Target: "ai", Methods: []string{"/ai.v1.AIService/*"}, Scope: "blade.rpc.ai.access", Callers: []string{"commerce"}, Identity: "user"},
			{Target: "ai", Methods: []string{"/ai.v1.AIService/*", "/ai.v1.AIService/Chat"}, Scope: "blade.rpc.ai.access", Callers: []string{"gateway"}, Identity: "user"},
			{Target: "ai", Methods: []string{"/ai.v1.AIService/Chat"}, Scope: "blade.rpc.machine", Callers: []string{"gateway"}, Identity: "user"},
			{Target: "ai", Methods: []string{"/ai.v1.AIService/Chat"}, Scope: "blade.rpc.ai.access", Callers: []string{"gateway"}, Identity: "admin"},
			{Target: "AI_BAD", Methods: []string{"/ai.v1.AIService/Chat"}, Scope: "blade.rpc.ai.access", Callers: []string{"gateway"}, Identity: "user"},
			{Target: "ai", Methods: []string{"ai.v1.AIService/Chat"}, Scope: "blade.rpc.ai.access", Callers: []string{"gateway"}, Identity: "user"},
		}
		for _, bad := range badCases {
			_, err := reg.CompileRPCPolicies([]contract.PolicyRule{bad})
			require.Error(t, err)
		}
	})

	t.Run("RejectsGlobalCallerCollisionWithinLegacy", func(t *testing.T) {
		legacy := []contract.PolicyRule{
			{Target: "ai", Methods: []string{"/ai.v1.AIService/Chat"}, Scope: "blade.rpc.ai.access", Callers: []string{"gateway"}, Identity: "user"},
			{Target: "ai", Methods: []string{"/ai.v1.AIService/Chat"}, Scope: "blade.rpc.ai.access", Callers: []string{"gateway", "desk"}, Identity: "either"},
		}
		_, err := reg.CompileRPCPolicies(legacy)
		require.Error(t, err)
		require.Contains(t, err.Error(), "policy conflict")
	})
}

func TestCompileRPCPolicies_NilRegistryImmutabilityAndDeterminism(t *testing.T) {
	legacyA := []contract.PolicyRule{
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/*"},
			Scope:    "blade.rpc.system.access",
			Callers:  []string{"gateway"},
			Identity: "user",
		},
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/ResolveBusinessAccess"},
			Scope:    "blade.rpc.system.business-access",
			Callers:  []string{"vpn", "gateway", "commerce"},
			Identity: "user",
		},
		{
			Target:   "auth",
			Methods:  []string{"/auth.v1.AuthService/UnlockAccounts", "/auth.v1.AuthService/GetClient"},
			Scope:    "blade.rpc.auth.access",
			Callers:  []string{"gateway"},
			Identity: "user",
		},
	}
	legacyB := []contract.PolicyRule{
		{
			Target:   "auth",
			Methods:  []string{"/auth.v1.AuthService/GetClient", "/auth.v1.AuthService/UnlockAccounts"},
			Scope:    "blade.rpc.auth.access",
			Callers:  []string{"gateway"},
			Identity: "user",
		},
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/ResolveBusinessAccess"},
			Scope:    "blade.rpc.system.business-access",
			Callers:  []string{"commerce", "gateway", "vpn"},
			Identity: "user",
		},
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/*"},
			Scope:    "blade.rpc.system.access",
			Callers:  []string{"gateway"},
			Identity: "user",
		},
	}

	var nilReg *contract.Registry
	outA, err := nilReg.CompileRPCPolicies(legacyA)
	require.NoError(t, err)
	outB, err := nilReg.CompileRPCPolicies(legacyB)
	require.NoError(t, err)

	// 验证输入切片未被原地修改。
	require.Equal(t, []string{"vpn", "gateway", "commerce"}, legacyA[1].Callers)
	require.Equal(t, []string{"/auth.v1.AuthService/UnlockAccounts", "/auth.v1.AuthService/GetClient"}, legacyA[2].Methods)

	// 验证精确规则严格位于通配符之前且输出字节完全一致。
	require.Equal(t, "/system.v1.SystemService/ResolveBusinessAccess", outA[1].Methods[0])
	require.Equal(t, "/system.v1.SystemService/*", outA[2].Methods[0])

	bytesA, err := contract.MarshalRPCPolicies(outA)
	require.NoError(t, err)
	bytesB, err := contract.MarshalRPCPolicies(outB)
	require.NoError(t, err)
	require.Equal(t, string(bytesA), string(bytesB))

	// 验证修改返回切片不影响后续编译。
	outA[0].Callers[0] = "tampered"
	outA2, err := nilReg.CompileRPCPolicies(legacyA)
	require.NoError(t, err)
	require.Equal(t, []string{"gateway"}, outA2[0].Callers)

	// 验证 nil / 空切片与 ParseRPCPolicies。
	emptyOut, err := nilReg.CompileRPCPolicies(nil)
	require.NoError(t, err)
	emptyBytes, err := contract.MarshalRPCPolicies(emptyOut)
	require.NoError(t, err)
	require.Equal(t, "[]\n", string(emptyBytes))

	parsed, err := contract.ParseRPCPolicies(bytesB)
	require.NoError(t, err)
	require.Equal(t, outB, parsed)

	_, err = contract.ParseRPCPolicies([]byte("null"))
	require.Error(t, err)
	_, err = contract.ParseRPCPolicies([]byte("[]{}"))
	require.Error(t, err)
	_, err = contract.ParseRPCPolicies([]byte(`[{"target":"a","unknown":1}]`))
	require.Error(t, err)
}

func TestDiffRPCPolicies(t *testing.T) {
	current := []contract.PolicyRule{
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/GetUser"},
			Scope:    "blade.rpc.system.identity",
			Callers:  []string{"vpn"},
			Identity: "machine",
		},
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/GetUser"},
			Scope:    "blade.rpc.system.identity",
			Callers:  []string{"gateway", "desk"},
			Identity: "user",
		},
		{
			Target:   "ai",
			Methods:  []string{"/ai.v1.AIService/*"},
			Scope:    "blade.rpc.ai.access",
			Callers:  []string{"gateway"},
			Identity: "user",
		},
	}
	compiled := []contract.PolicyRule{
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/GetUser"},
			Scope:    "blade.rpc.system.identity",
			Callers:  []string{"vpn"},
			Identity: "machine",
		},
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/GetUser"},
			Scope:    "blade.rpc.system.identity",
			Callers:  []string{"gateway", "desk"},
			Identity: "either",
		},
		{
			Target:   "commerce",
			Methods:  []string{"/commerce.v1.CommerceService/*"},
			Scope:    "blade.rpc.commerce.access",
			Callers:  []string{"gateway"},
			Identity: "user",
		},
	}

	diff := contract.DiffRPCPolicies(current, compiled)
	require.True(t, diff.HasChanges())
	require.Len(t, diff.Added, 1)
	require.Equal(t, "commerce", diff.Added[0].Target)
	require.Len(t, diff.Removed, 1)
	require.Equal(t, "ai", diff.Removed[0].Target)
	require.Len(t, diff.Changed, 1)
	require.Equal(t, "user", diff.Changed[0].Before.Identity)
	require.Equal(t, "either", diff.Changed[0].After.Identity)

	require.Equal(t, []string{"ai", "commerce", "system"}, diff.Targets)
	require.Equal(t, []string{"desk", "gateway"}, diff.Callers)
	require.Equal(t, []string{"ai", "commerce", "desk", "gateway", "system"}, diff.AllServices)

	noDiff := contract.DiffRPCPolicies(compiled, compiled)
	require.False(t, noDiff.HasChanges())
}
