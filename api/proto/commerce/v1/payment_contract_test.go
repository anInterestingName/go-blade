// Package commercev1_test 验证网关充值 Protobuf 契约扩展与字段安全边界的一致性。
package commercev1_test

import (
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	cv1 "github.com/go-blade/api/proto/commerce/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestPaymentHTTPContract 验证充值 27 个 RPC 的 Protobuf 契约扩展、权限、字段边界和公开通知配置。
func TestPaymentHTTPContract(t *testing.T) {
	service := cv1.File_api_proto_commerce_v1_payment_proto.Services().ByName("CommercePaymentService")
	if service == nil {
		t.Fatal("未找到 CommercePaymentService 服务描述")
	}
	svcOpts, ok := proto.GetExtension(service.Options(), bladev1.E_Service).(*bladev1.ServiceOptions)
	if !ok || svcOpts == nil {
		t.Fatal("CommercePaymentService 缺少 blade.v1.service 契约选项")
	}
	if svcOpts.GetLogicalService() != "commerce" ||
		svcOpts.GetDefaultRpcScope() != "blade.rpc.commerce.access" ||
		svcOpts.GetDefaultRpcIdentity() != bladev1.RpcIdentity_USER ||
		!svcOpts.GetGatewayExposed() ||
		svcOpts.GetBackendAuthMode() != bladev1.BackendAuthMode_REALTIME_RESOLVE {
		t.Fatalf("CommercePaymentService 服务级契约选项不符合预期: %+v", svcOpts)
	}
	profile := svcOpts.GetDefaultHttpProfile()
	if profile == nil || profile.GetTenantMode() != bladev1.TenantMode_COMMERCE_FIXED ||
		profile.GetErrorProfile() != bladev1.ErrorProfile_PAYMENT ||
		!profile.GetNoStore() || !profile.GetOmitAuditPayload() {
		t.Fatalf("CommercePaymentService HTTP 治理默认值不符合预期: %+v", profile)
	}

	methods := service.Methods()
	if methods.Len() != 27 {
		t.Fatalf("CommercePaymentService RPC 数量异常: got %d want 27", methods.Len())
	}

	expectedPerms := map[string]string{
		"GetPaymentSettings":         cv1.PermissionPaymentSettingsView,
		"SavePaymentSettings":        cv1.PermissionPaymentSettingsEdit,
		"SavePaymentMerchant":        cv1.PermissionPaymentSettingsEdit,
		"DeletePaymentMerchant":      cv1.PermissionPaymentSettingsEdit,
		"ReplacePaymentCredential":   cv1.PermissionPaymentSettingsEdit,
		"SavePaymentBinding":         cv1.PermissionPaymentSettingsEdit,
		"SaveRechargePackage":        cv1.PermissionPaymentSettingsEdit,
		"SaveCustomRechargePolicy":   cv1.PermissionPaymentSettingsEdit,
		"TestPaymentMerchant":        cv1.PermissionPaymentSettingsEdit,
		"ListRechargeOptions":        cv1.PermissionMyRecharge,
		"CheckoutRecharge":           cv1.PermissionMyRecharge,
		"ListMyRecharges":            cv1.PermissionMyRecharge,
		"GetMyRecharge":              cv1.PermissionMyRecharge,
		"CancelMyRecharge":           cv1.PermissionMyRecharge,
		"ApplyMyRefund":              cv1.PermissionMyRecharge,
		"CancelMyRefund":             cv1.PermissionMyRecharge,
		"ListRecharges":              cv1.PermissionRechargeView,
		"GetRecharge":                cv1.PermissionRechargeView,
		"ListRefundReviews":          cv1.PermissionRechargeView,
		"GetRefundReviewContext":     cv1.PermissionRechargeView,
		"RefundRecharge":             cv1.PermissionRechargeRefund,
		"ApproveRefundReview":        cv1.PermissionRechargeRefund,
		"RejectRefundReview":         cv1.PermissionRechargeRefund,
		"ResolveManualRefund":        cv1.PermissionRechargeRefund,
		"ListRechargeDiscrepancies":  cv1.PermissionPaymentReconcileView,
		"ResolveRechargeDiscrepancy": cv1.PermissionPaymentReconcileResolve,
	}

	seenHTTP := make(map[string]string, methods.Len()+1)
	for i := 0; i < methods.Len(); i++ {
		m := methods.Get(i)
		name := string(m.Name())
		mOpts, ok := proto.GetExtension(m.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if !ok || mOpts == nil || mOpts.GetHttp() == nil || mOpts.GetAuth() == nil {
			t.Fatalf("RPC %s 缺少 blade.v1.method.http 或 auth 选项", name)
		}
		httpOpts := mOpts.GetHttp()
		authOpts := mOpts.GetAuth()
		key := httpOpts.GetMethod() + " " + httpOpts.GetPath()
		if prev, dup := seenHTTP[key]; dup {
			t.Fatalf("重复路由契约 %s: %s 与 %s", key, prev, name)
		}
		seenHTTP[key] = name

		if name == "NotifyPayment" {
			if httpOpts.GetMethod() != "POST" ||
				!strings.HasSuffix(httpOpts.GetPath(), "/notify/{channel}/{merchant_id}") ||
				!httpOpts.GetCustomHandler() ||
				httpOpts.GetRateLimitGroup() != "payment-notify" ||
				len(httpOpts.GetAdditionalBindings()) != 1 ||
				httpOpts.GetAdditionalBindings()[0].GetMethod() != "GET" ||
				authOpts.GetAccess() != bladev1.AccessLevel_PUBLIC ||
				authOpts.GetBackendAuthMode() != bladev1.BackendAuthMode_GATEWAY_DELEGATED ||
				mOpts.GetRpc() == nil ||
				mOpts.GetRpc().GetIdentity() != bladev1.RpcIdentity_MACHINE ||
				len(mOpts.GetRpc().GetCallers()) != 1 || mOpts.GetRpc().GetCallers()[0] != "gateway" {
				t.Fatalf("NotifyPayment 公开及机器调用边界不符合契约: %+v", mOpts)
			}
			continue
		}

		wantPerm, ok := expectedPerms[name]
		if !ok {
			t.Fatalf("未登记预期权限的支付 RPC: %s", name)
		}
		if authOpts.GetAccess() != bladev1.AccessLevel_PERMISSION ||
			len(authOpts.GetPermissions()) != 1 ||
			authOpts.GetPermissions()[0] != wantPerm ||
			!authOpts.GetExactPermission() {
			t.Fatalf("RPC %s 权限契约不符合预期: got %+v want %s (exact=true)", name, authOpts, wantPerm)
		}
		if name == "ApplyMyRefund" {
			if !httpOpts.GetCustomHandler() ||
				httpOpts.GetIdempotentMode() != bladev1.IdempotentMode_BYPASS_REPLAY ||
				httpOpts.GetRateLimitGroup() != "payment-user-refund" {
				t.Fatalf("ApplyMyRefund 限流与幂等契约不符合预期: %+v", httpOpts)
			}
		}
	}

	// 验证 CheckoutRechargeRequest.client_ip 与凭据 write_only 标注。
	msgs := cv1.File_api_proto_commerce_v1_payment_proto.Messages()
	checkoutReq := msgs.ByName("CheckoutRechargeRequest")
	if checkoutReq == nil {
		t.Fatal("未找到 CheckoutRechargeRequest")
	}
	clientIPField := checkoutReq.Fields().ByName("client_ip")
	if clientIPField == nil {
		t.Fatal("CheckoutRechargeRequest 缺少 client_ip 字段")
	}
	clientIPOpts, _ := proto.GetExtension(clientIPField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
	if clientIPOpts == nil || !clientIPOpts.GetServerInjected() {
		t.Fatal("CheckoutRechargeRequest.client_ip 必须标注 server_injected=true")
	}

	// 验证 CheckoutRechargeRequest、RechargeOptions、RechargeOrder 的优惠码扩展字段与 CancelMyRecharge 路由。
	if field := checkoutReq.Fields().ByName("promo_code"); field == nil || field.Number() != 11 {
		t.Fatalf("CheckoutRechargeRequest.promo_code 字段号异常: %v", field)
	}
	expectedAmt := checkoutReq.Fields().ByName("expected_amount_fen")
	if expectedAmt == nil || expectedAmt.Number() != 12 {
		t.Fatalf("CheckoutRechargeRequest.expected_amount_fen 字段号异常: %v", expectedAmt)
	}
	expectedAmtOpts, _ := proto.GetExtension(expectedAmt.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
	if expectedAmtOpts == nil || !expectedAmtOpts.GetIdString() {
		t.Fatal("CheckoutRechargeRequest.expected_amount_fen 必须标注 id_string=true")
	}

	optionsMsg := msgs.ByName("RechargeOptions")
	if optionsMsg == nil {
		t.Fatal("未找到 RechargeOptions")
	}
	if field := optionsMsg.Fields().ByName("promo_enabled"); field == nil || field.Number() != 5 || field.Kind() != protoreflect.BoolKind {
		t.Fatalf("RechargeOptions.promo_enabled 定义异常: %v", field)
	}

	orderMsg := msgs.ByName("RechargeOrder")
	if orderMsg == nil {
		t.Fatal("未找到 RechargeOrder")
	}
	for name, num := range map[string]protoreflect.FieldNumber{
		"original_amount_fen": 16,
		"discount_amount_fen": 17,
		"promo_bonus_points":  18,
		"promo_code":          19,
	} {
		fd := orderMsg.Fields().ByName(protoreflect.Name(name))
		if fd == nil || fd.Number() != num || fd.Kind() != protoreflect.StringKind {
			t.Fatalf("RechargeOrder.%s 字段定义异常: got %v want string field #%d", name, fd, num)
		}
	}
	if fd := orderMsg.Fields().ByName("user_refundable"); fd == nil || fd.Number() != 20 || fd.Kind() != protoreflect.BoolKind {
		t.Fatalf("RechargeOrder.user_refundable 字段定义异常: %v", fd)
	}
	if fd := orderMsg.Fields().ByName("user_refund_disabled_reason"); fd == nil || fd.Number() != 21 || fd.Kind() != protoreflect.StringKind {
		t.Fatalf("RechargeOrder.user_refund_disabled_reason 字段定义异常: %v", fd)
	}
	if fd := orderMsg.Fields().ByName("user_refund_ticket"); fd == nil || fd.Number() != 22 || fd.Kind() != protoreflect.MessageKind {
		t.Fatalf("RechargeOrder.user_refund_ticket 字段定义异常: %v", fd)
	}

	cancelMethod := service.Methods().ByName("CancelMyRecharge")
	if cancelMethod == nil {
		t.Fatal("CommercePaymentService 缺少 CancelMyRecharge")
	}
	cancelOpts, _ := proto.GetExtension(cancelMethod.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	if cancelOpts == nil || cancelOpts.GetHttp().GetMethod() != "POST" ||
		cancelOpts.GetHttp().GetPath() != "/blade-commerce/me/recharge/cancel" ||
		cancelOpts.GetHttp().GetRequestMode() != bladev1.RequestMode_JSON_STRICT {
		t.Fatalf("CancelMyRecharge 契约选项不符合预期: %+v", cancelOpts)
	}

	resolveManualMethod := service.Methods().ByName("ResolveManualRefund")
	if resolveManualMethod == nil {
		t.Fatal("CommercePaymentService 缺少 ResolveManualRefund")
	}
	resolveManualOpts, _ := proto.GetExtension(resolveManualMethod.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	if resolveManualOpts == nil || resolveManualOpts.GetHttp().GetMethod() != "POST" ||
		resolveManualOpts.GetHttp().GetPath() != "/blade-commerce/payment/refund/manual-resolve" ||
		resolveManualOpts.GetHttp().GetRequestMode() != bladev1.RequestMode_JSON_STRICT ||
		resolveManualOpts.GetHttp().GetResponseMode() != bladev1.ResponseMode_PROTO_JSON ||
		resolveManualOpts.GetHttp().GetAuditObjectField() != "id" {
		t.Fatalf("ResolveManualRefund 契约选项不符合预期: %+v", resolveManualOpts)
	}

	resolveManualReq := msgs.ByName("ResolveManualRefundRequest")
	if resolveManualReq == nil {
		t.Fatal("未找到 ResolveManualRefundRequest")
	}
	for _, tc := range []struct {
		name     protoreflect.Name
		num      protoreflect.FieldNumber
		required bool
		idString bool
	}{
		{name: "id", num: 1, required: true, idString: true},
		{name: "revision", num: 2, required: true, idString: true},
		{name: "outcome", num: 3, required: true, idString: false},
		{name: "note", num: 4, required: true, idString: false},
		{name: "channel_refund_no", num: 5, required: false, idString: false},
	} {
		fd := resolveManualReq.Fields().ByName(tc.name)
		if fd == nil || fd.Number() != tc.num || fd.Kind() != protoreflect.StringKind {
			t.Fatalf("ResolveManualRefundRequest.%s 字段定义异常: got %v want string #%d", tc.name, fd, tc.num)
		}
		fOpts, _ := proto.GetExtension(fd.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		if fOpts.GetRequired() != tc.required || fOpts.GetIdString() != tc.idString {
			t.Fatalf("ResolveManualRefundRequest.%s 校验选项异常: got required=%v id_string=%v want required=%v id_string=%v",
				tc.name, fOpts.GetRequired(), fOpts.GetIdString(), tc.required, tc.idString)
		}
	}

	refundMsg := msgs.ByName("RechargeRefund")
	if refundMsg == nil {
		t.Fatal("未找到 RechargeRefund")
	}
	for name, num := range map[string]protoreflect.FieldNumber{
		"manual_resolved_by":     22,
		"manual_resolved_at":     23,
		"manual_resolution_note": 24,
	} {
		fd := refundMsg.Fields().ByName(protoreflect.Name(name))
		if fd == nil || fd.Number() != num || fd.Kind() != protoreflect.StringKind {
			t.Fatalf("RechargeRefund.%s 字段定义异常: got %v want string #%d", name, fd, num)
		}
	}

	reviewListMsg := msgs.ByName("RefundReviewList")
	if reviewListMsg == nil {
		t.Fatal("未找到 RefundReviewList")
	}
	if fd := reviewListMsg.Fields().ByName("manual_confirm_count"); fd == nil || fd.Number() != 6 || fd.Kind() != protoreflect.Int64Kind {
		t.Fatalf("RefundReviewList.manual_confirm_count 字段定义异常: %v", fd)
	}

	for _, msgName := range []string{"SavePaymentMerchantRequest", "ReplacePaymentCredentialRequest"} {
		msg := msgs.ByName(protoreflect.Name(msgName))
		if msg == nil {
			t.Fatalf("未找到 %s", msgName)
		}
		fd := msg.Fields().ByName("credential_fields")
		if fd == nil {
			t.Fatalf("%s 缺少 credential_fields", msgName)
		}
		fOpts, _ := proto.GetExtension(fd.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		if fOpts == nil || !fOpts.GetWriteOnly() || !fd.IsMap() {
			t.Fatalf("%s.credential_fields 必须为 write_only=true 的字典", msgName)
		}
	}
}
