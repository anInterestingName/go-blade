// Package v1_test 验证 VPNService Protobuf 契约、权限常量与新增冻结/吊销/删除接口扩展的一致性。
package v1_test

import (
	"slices"
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestVPNServiceContractAnnotations(t *testing.T) {
	svcDesc := vpnv1.File_api_proto_vpn_v1_vpn_proto.Services().ByName("VPNService")
	if svcDesc == nil {
		t.Fatal("未找到 VPNService 服务描述")
	}

	svcOpts, ok := proto.GetExtension(svcDesc.Options(), bladev1.E_Service).(*bladev1.ServiceOptions)
	if !ok || svcOpts == nil {
		t.Fatal("VPNService 缺少 blade.v1.service 契约选项")
	}
	if svcOpts.GetLogicalService() != "vpn" ||
		svcOpts.GetDefaultRpcScope() != "blade.rpc.vpn.access" ||
		svcOpts.GetDefaultRpcIdentity() != bladev1.RpcIdentity_USER ||
		!svcOpts.GetGatewayExposed() ||
		svcOpts.GetBackendAuthMode() != bladev1.BackendAuthMode_REALTIME_RESOLVE {
		t.Fatalf("VPNService 服务级契约选项不符合预期: %+v", svcOpts)
	}
	profile := svcOpts.GetDefaultHttpProfile()
	if profile == nil ||
		profile.GetJsonNaming() != bladev1.JsonNaming_CAMEL_CASE ||
		!profile.GetNoStore() ||
		!profile.GetOmitAuditPayload() ||
		profile.GetTenantMode() != bladev1.TenantMode_REQUIRED {
		t.Fatalf("VPNService 默认 HTTP 治理配置不符合预期: %+v", profile)
	}

	if vpnv1.PermissionAccountDelete != "vpn:account:delete" {
		t.Fatalf("PermissionAccountDelete mismatch: got %q", vpnv1.PermissionAccountDelete)
	}
	if !vpnv1.IsAccountManagementPermission(vpnv1.PermissionAccountDelete) || !vpnv1.IsVPNPermission(vpnv1.PermissionAccountDelete) {
		t.Fatal("PermissionAccountDelete 必须被纳入 IsAccountManagementPermission 与 IsVPNPermission")
	}

	methods := svcDesc.Methods()
	if methods.Len() != 40 {
		t.Fatalf("VPNService RPC 数量异常: got %d want 40", methods.Len())
	}

	seenHTTP := make(map[string]string, methods.Len())
	for i := 0; i < methods.Len(); i++ {
		m := methods.Get(i)
		name := string(m.Name())
		mOpts, ok := proto.GetExtension(m.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if !ok || mOpts == nil || mOpts.GetHttp() == nil || mOpts.GetAuth() == nil {
			t.Fatalf("RPC %s 缺少 blade.v1.method.http 或 auth 选项", name)
		}
		httpOpts := mOpts.GetHttp()
		key := httpOpts.GetMethod() + " " + httpOpts.GetPath()
		if prev, dup := seenHTTP[key]; dup {
			t.Fatalf("重复 HTTP 路由 %s: %s 与 %s", key, prev, name)
		}
		seenHTTP[key] = name
		if !strings.HasPrefix(httpOpts.GetPath(), "/blade-vpn/") {
			t.Fatalf("VPN 路由前缀异常: %s -> %s", name, key)
		}
	}
	for _, inbound := range []struct {
		name       protoreflect.Name
		method     string
		path       string
		request    bladev1.RequestMode
		permission string
	}{
		{"GetPanelInbounds", "GET", "/blade-vpn/panel/inbounds", bladev1.RequestMode_QUERY, vpnv1.PermissionPanelView},
		{"RefreshPanelInbounds", "POST", "/blade-vpn/panel/inbounds/refresh", bladev1.RequestMode_JSON_STRICT, vpnv1.PermissionPanelProbe},
		{"ListInboundReview", "GET", "/blade-vpn/panel/inbounds/review", bladev1.RequestMode_QUERY, vpnv1.PermissionPanelEdit},
		{"ApplyInboundReview", "POST", "/blade-vpn/panel/inbounds/review", bladev1.RequestMode_JSON_STRICT, vpnv1.PermissionPanelEdit},
		{"SetInboundRollout", "POST", "/blade-vpn/panel/inbounds/rollout", bladev1.RequestMode_JSON_STRICT, vpnv1.PermissionPanelEdit},
	} {
		method := methods.ByName(inbound.name)
		if method == nil {
			t.Fatalf("缺少 RPC %s", inbound.name)
		}
		opts := proto.GetExtension(method.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if opts.GetHttp().GetMethod() != inbound.method || opts.GetHttp().GetPath() != inbound.path ||
			opts.GetHttp().GetRequestMode() != inbound.request || opts.GetHttp().GetResponseMode() != bladev1.ResponseMode_PROTO_JSON ||
			opts.GetAuth().GetAccess() != bladev1.AccessLevel_PERMISSION || opts.GetAuth().GetTenantMode() != bladev1.TenantMode_PLATFORM_ONLY ||
			!opts.GetAuth().GetExactPermission() || !slices.Equal(opts.GetAuth().GetPermissions(), []string{inbound.permission}) {
			t.Fatalf("%s 入站目录契约注解不符合预期: %+v", inbound.name, opts)
		}
	}

	// 验证新增 3 个 RPC 的精确路径、鉴权策略与请求响应模式。
	revokeAccount := methods.ByName("RevokeAccountSubscription")
	if revokeAccount == nil {
		t.Fatal("缺少 RPC RevokeAccountSubscription")
	}
	raOpts := proto.GetExtension(revokeAccount.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	if raOpts.GetHttp().GetMethod() != "POST" ||
		raOpts.GetHttp().GetPath() != "/blade-vpn/accounts/manage/revoke" ||
		raOpts.GetHttp().GetRequestMode() != bladev1.RequestMode_JSON_STRICT ||
		raOpts.GetHttp().GetResponseMode() != bladev1.ResponseMode_VO_ADAPTER ||
		!raOpts.GetHttp().GetBeforeInvokeHook() ||
		raOpts.GetAuth().GetAccess() != bladev1.AccessLevel_PERMISSION ||
		!slices.Equal(raOpts.GetAuth().GetPermissions(), []string{vpnv1.PermissionAccountState}) ||
		!raOpts.GetAuth().GetExactPermission() {
		t.Fatalf("RevokeAccountSubscription 契约注解不符合预期: %+v", raOpts)
	}

	deleteAccount := methods.ByName("DeleteAccount")
	if deleteAccount == nil {
		t.Fatal("缺少 RPC DeleteAccount")
	}
	daOpts := proto.GetExtension(deleteAccount.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	if daOpts.GetHttp().GetMethod() != "POST" ||
		daOpts.GetHttp().GetPath() != "/blade-vpn/accounts/manage/delete" ||
		daOpts.GetHttp().GetRequestMode() != bladev1.RequestMode_JSON_STRICT ||
		daOpts.GetHttp().GetResponseMode() != bladev1.ResponseMode_PROTO_JSON ||
		!daOpts.GetHttp().GetBeforeInvokeHook() ||
		daOpts.GetAuth().GetAccess() != bladev1.AccessLevel_PERMISSION ||
		!slices.Equal(daOpts.GetAuth().GetPermissions(), []string{vpnv1.PermissionAccountDelete}) ||
		!daOpts.GetAuth().GetExactPermission() {
		t.Fatalf("DeleteAccount 契约注解不符合预期: %+v", daOpts)
	}

	revokeMine := methods.ByName("RevokeMySubscriptionLink")
	if revokeMine == nil {
		t.Fatal("缺少 RPC RevokeMySubscriptionLink")
	}
	rmOpts := proto.GetExtension(revokeMine.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	if rmOpts.GetHttp().GetMethod() != "POST" ||
		rmOpts.GetHttp().GetPath() != "/blade-vpn/subscriptions/mine/revoke-link" ||
		rmOpts.GetHttp().GetRequestMode() != bladev1.RequestMode_JSON_STRICT ||
		rmOpts.GetHttp().GetResponseMode() != bladev1.ResponseMode_PROTO_JSON ||
		rmOpts.GetAuth().GetAccess() != bladev1.AccessLevel_PERMISSION ||
		rmOpts.GetAuth().GetPermissionMode() != bladev1.PermissionMode_ALL ||
		!slices.Equal(rmOpts.GetAuth().GetPermissions(), []string{vpnv1.PermissionSubscriptionView, vpnv1.PermissionSubscriptionLink}) ||
		!rmOpts.GetAuth().GetExactPermission() {
		t.Fatalf("RevokeMySubscriptionLink 契约注解不符合预期: %+v", rmOpts)
	}

	resetUsage := methods.ByName("ResetAccountUsage")
	if resetUsage == nil {
		t.Fatal("缺少 RPC ResetAccountUsage")
	}
	ruOpts := proto.GetExtension(resetUsage.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	if ruOpts.GetHttp().GetMethod() != "POST" ||
		ruOpts.GetHttp().GetPath() != "/blade-vpn/accounts/manage/reset-usage" ||
		ruOpts.GetHttp().GetRequestMode() != bladev1.RequestMode_JSON_STRICT ||
		ruOpts.GetHttp().GetResponseMode() != bladev1.ResponseMode_VO_ADAPTER ||
		ruOpts.GetHttp().GetErrorProfile() != bladev1.ErrorProfile_VPN_MANAGED ||
		!ruOpts.GetHttp().GetBeforeInvokeHook() ||
		ruOpts.GetHttp().GetAuditObjectField() != "account_id" ||
		ruOpts.GetAuth().GetAccess() != bladev1.AccessLevel_PERMISSION ||
		!slices.Equal(ruOpts.GetAuth().GetPermissions(), []string{vpnv1.PermissionAccountQuota}) ||
		!ruOpts.GetAuth().GetExactPermission() {
		t.Fatalf("ResetAccountUsage 契约注解不符合预期: %+v", ruOpts)
	}

	submitChange := methods.ByName("SubmitAccountChange")
	if submitChange == nil {
		t.Fatal("缺少 RPC SubmitAccountChange")
	}
	scOpts := proto.GetExtension(submitChange.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	var hasUpdateBinding bool
	for _, b := range scOpts.GetHttp().GetAdditionalBindings() {
		if b.GetMethod() == "POST" && b.GetPath() == "/blade-vpn/accounts/manage/update" {
			hasUpdateBinding = true
			if !slices.Equal(b.GetPermissionsOverride(), []string{vpnv1.PermissionAccountState, vpnv1.PermissionAccountQuota, vpnv1.PermissionAccountExpiry}) {
				t.Fatalf("/manage/update permissions_override 异常: %v", b.GetPermissionsOverride())
			}
		}
	}
	if !hasUpdateBinding {
		t.Fatal("SubmitAccountChange 缺少 /blade-vpn/accounts/manage/update additional_binding")
	}

	// 验证新增消息字段及 id_string 注解。
	msgs := vpnv1.File_api_proto_vpn_v1_vpn_proto.Messages()
	for _, tc := range []struct {
		msg      string
		field    string
		idString bool
		required bool
	}{
		{"AccountChangeRequest", "reason", false, false},
		{"AccountView", "frozen", false, false},
		{"AccountView", "freeze_reason", false, false},
		{"AccountView", "lifecycle", false, false},
		{"AccountLifecycleSummary", "has_active_subscription", false, false},
		{"AccountLifecycleSummary", "active_subscription_count", false, false},
		{"AccountLifecycleSummary", "pending_renewal_count", false, false},
		{"AccountLifecycleSummary", "has_scheduled_downgrade", false, false},
		{"AccountLifecycleSummary", "local_service_expires_at", false, false},
		{"AccountLifecycleSummary", "current_cycle_expires_at", false, false},
		{"AccountLifecycleSummary", "expiry_drifted", false, false},
		{"AccountLifecycleSummary", "has_in_flight_block", false, false},
		{"AccountLifecycleSummary", "in_flight_block_code", false, false},
		{"SubscriptionView", "freeze_reason", false, false},
		{"SubscriptionView", "cancel_reason", false, false},
		{"RevokeAccountSubscriptionRequest", "account_id", true, true},
		{"ResetAccountUsageRequest", "account_id", true, true},
		{"DeleteAccountRequest", "account_id", true, true},
		{"DeleteAccountRequest", "force", false, false},
		{"DeleteAccountResponse", "account_id", true, false},
		{"DeleteAccountResponse", "deleted", false, false},
		{"DeleteAccountResponse", "remote_status", false, false},
		{"DeleteAccountResponse", "ghost_cleaned", false, false},
		{"DeleteAccountResponse", "terminated_subscriptions", false, false},
	} {
		m := msgs.ByName(protoreflect.Name(tc.msg))
		if m == nil {
			t.Fatalf("未找到消息 %s", tc.msg)
		}
		fd := m.Fields().ByName(protoreflect.Name(tc.field))
		if fd == nil {
			t.Fatalf("未找到字段 %s.%s", tc.msg, tc.field)
		}
		fOpts, _ := proto.GetExtension(fd.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		if tc.idString && (fOpts == nil || !fOpts.GetIdString()) {
			t.Fatalf("%s.%s 必须标注 id_string=true", tc.msg, tc.field)
		}
		if tc.required && (fOpts == nil || !fOpts.GetRequired()) {
			t.Fatalf("%s.%s 必须标注 required=true", tc.msg, tc.field)
		}
	}
}

func TestAccountChangePermissions(t *testing.T) {
	enabled := true
	quota := int64(1024)
	expiry := int64(1700000000)

	cases := []struct {
		name string
		req  *vpnv1.AccountChangeRequest
		want []string
	}{
		{"nil", nil, nil},
		{"create", &vpnv1.AccountChangeRequest{Action: "create"}, []string{vpnv1.PermissionAccountCreate}},
		{"state", &vpnv1.AccountChangeRequest{Action: "state"}, []string{vpnv1.PermissionAccountState}},
		{"quota", &vpnv1.AccountChangeRequest{Action: "quota"}, []string{vpnv1.PermissionAccountQuota}},
		{"expiry", &vpnv1.AccountChangeRequest{Action: "expiry"}, []string{vpnv1.PermissionAccountExpiry}},
		{"update_empty", &vpnv1.AccountChangeRequest{Action: "update"}, nil},
		{"update_state_only", &vpnv1.AccountChangeRequest{Action: "update", Enabled: &enabled}, []string{vpnv1.PermissionAccountState}},
		{"update_quota_expiry", &vpnv1.AccountChangeRequest{Action: "update", QuotaBytes: &quota, ExpiresAt: &expiry}, []string{vpnv1.PermissionAccountQuota, vpnv1.PermissionAccountExpiry}},
		{"update_all", &vpnv1.AccountChangeRequest{Action: "update", Enabled: &enabled, QuotaBytes: &quota, ExpiresAt: &expiry}, []string{vpnv1.PermissionAccountState, vpnv1.PermissionAccountQuota, vpnv1.PermissionAccountExpiry}},
		{"unknown", &vpnv1.AccountChangeRequest{Action: "other"}, nil},
	}

	for _, tc := range cases {
		got := vpnv1.AccountChangePermissions(tc.req)
		if !slices.Equal(got, tc.want) {
			t.Fatalf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}
