// Package commercev1_test 验证充值优惠码 Protobuf 契约、权限、脱敏边界和大整数精度。
package commercev1_test

import (
	"encoding/json"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	cv1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestPromoHTTPContract 验证 CommercePromoService 的 12 个 RPC 路由、权限、限流、审计和字段安全契约。
func TestPromoHTTPContract(t *testing.T) {
	service := cv1.File_api_proto_commerce_v1_promo_proto.Services().ByName("CommercePromoService")
	if service == nil {
		t.Fatal("未找到 CommercePromoService 服务描述")
	}
	svcOpts, ok := proto.GetExtension(service.Options(), bladev1.E_Service).(*bladev1.ServiceOptions)
	if !ok || svcOpts == nil {
		t.Fatal("CommercePromoService 缺少 blade.v1.service 契约选项")
	}
	if svcOpts.GetLogicalService() != "commerce" ||
		svcOpts.GetDefaultRpcScope() != "blade.rpc.commerce.access" ||
		svcOpts.GetDefaultRpcIdentity() != bladev1.RpcIdentity_USER ||
		!svcOpts.GetGatewayExposed() ||
		svcOpts.GetBackendAuthMode() != bladev1.BackendAuthMode_REALTIME_RESOLVE {
		t.Fatalf("CommercePromoService 服务级契约选项不符合预期: %+v", svcOpts)
	}
	profile := svcOpts.GetDefaultHttpProfile()
	if profile == nil ||
		profile.GetJsonNaming() != bladev1.JsonNaming_SNAKE_CASE ||
		profile.GetTenantMode() != bladev1.TenantMode_COMMERCE_FIXED ||
		profile.GetErrorProfile() != bladev1.ErrorProfile_PAYMENT ||
		!profile.GetNoStore() || !profile.GetOmitAuditPayload() {
		t.Fatalf("CommercePromoService HTTP 治理默认值不符合预期: %+v", profile)
	}

	methods := service.Methods()
	if methods.Len() != 12 {
		t.Fatalf("CommercePromoService RPC 数量异常: got %d want 12", methods.Len())
	}

	type rpcSpec struct {
		httpMethod string
		path       string
		perm       string
		reqMode    bladev1.RequestMode
		respMode   bladev1.ResponseMode
		custom     bool
		rateLimit  string
		idempotent bladev1.IdempotentMode
	}
	expected := map[string]rpcSpec{
		"ListPromoCampaigns":    {"GET", "/blade-commerce/promo/campaign/list", cv1.PermissionPromoView, bladev1.RequestMode_QUERY, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"GetPromoCampaign":      {"GET", "/blade-commerce/promo/campaign/detail", cv1.PermissionPromoView, bladev1.RequestMode_QUERY, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"SavePromoCampaign":     {"POST", "/blade-commerce/promo/campaign/submit", cv1.PermissionPromoEdit, bladev1.RequestMode_JSON_STRICT, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"SetPromoCampaignState": {"POST", "/blade-commerce/promo/campaign/state", cv1.PermissionPromoEdit, bladev1.RequestMode_JSON_STRICT, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"CreatePromoCodes":      {"POST", "/blade-commerce/promo/code/create", cv1.PermissionPromoCodeGenerate, bladev1.RequestMode_JSON_STRICT, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_BYPASS_REPLAY},
		"ListPromoBatches":      {"GET", "/blade-commerce/promo/batch/list", cv1.PermissionPromoView, bladev1.RequestMode_QUERY, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"RevokePromoBatch":      {"POST", "/blade-commerce/promo/batch/revoke", cv1.PermissionPromoCodeGenerate, bladev1.RequestMode_JSON_STRICT, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"ExportPromoBatchCodes": {"GET", "/blade-commerce/promo/batch/export", cv1.PermissionPromoCodeExport, bladev1.RequestMode_REQUEST_MODE_CUSTOM, bladev1.ResponseMode_RESPONSE_MODE_CUSTOM, true, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"ListPromoCodes":        {"GET", "/blade-commerce/promo/code/list", cv1.PermissionPromoView, bladev1.RequestMode_QUERY, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"RevokePromoCode":       {"POST", "/blade-commerce/promo/code/revoke", cv1.PermissionPromoCodeGenerate, bladev1.RequestMode_JSON_STRICT, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"ListPromoUsages":       {"GET", "/blade-commerce/promo/usage/list", cv1.PermissionPromoView, bladev1.RequestMode_QUERY, bladev1.ResponseMode_PROTO_JSON, false, "", bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		"PreviewRechargePromo":  {"POST", "/blade-commerce/promo/preview", cv1.PermissionMyRecharge, bladev1.RequestMode_JSON_STRICT, bladev1.ResponseMode_PROTO_JSON, false, "promo-preview", bladev1.IdempotentMode_BYPASS_REPLAY},
	}

	seenHTTP := make(map[string]string, methods.Len())
	for i := 0; i < methods.Len(); i++ {
		m := methods.Get(i)
		name := string(m.Name())
		want, ok := expected[name]
		if !ok {
			t.Fatalf("未登记预期的优惠码 RPC: %s", name)
		}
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

		if httpOpts.GetMethod() != want.httpMethod ||
			httpOpts.GetPath() != want.path ||
			httpOpts.GetRequestMode() != want.reqMode ||
			httpOpts.GetResponseMode() != want.respMode ||
			httpOpts.GetCustomHandler() != want.custom ||
			httpOpts.GetRateLimitGroup() != want.rateLimit ||
			httpOpts.GetIdempotentMode() != want.idempotent {
			t.Fatalf("RPC %s HTTP 契约不符合预期: got %+v want %+v", name, httpOpts, want)
		}
		if authOpts.GetAccess() != bladev1.AccessLevel_PERMISSION ||
			len(authOpts.GetPermissions()) != 1 ||
			authOpts.GetPermissions()[0] != want.perm ||
			!authOpts.GetExactPermission() {
			t.Fatalf("RPC %s 权限契约不符合预期: got %+v want %s (exact=true)", name, authOpts, want.perm)
		}
	}

	// 验证敏感 write_only、server_injected 字段及可选 per_user_limit presence。
	msgs := cv1.File_api_proto_commerce_v1_promo_proto.Messages()
	createReq := msgs.ByName("CreatePromoCodesRequest")
	if createReq == nil {
		t.Fatal("未找到 CreatePromoCodesRequest")
	}
	customCodeFD := createReq.Fields().ByName("custom_code")
	if customCodeFD == nil {
		t.Fatal("CreatePromoCodesRequest 缺少 custom_code")
	}
	customCodeOpts, _ := proto.GetExtension(customCodeFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
	if customCodeOpts == nil || !customCodeOpts.GetWriteOnly() {
		t.Fatal("CreatePromoCodesRequest.custom_code 必须标注 write_only=true")
	}
	perUserReqFD := createReq.Fields().ByName("per_user_limit")
	if perUserReqFD == nil || !perUserReqFD.HasPresence() {
		t.Fatal("CreatePromoCodesRequest.per_user_limit 必须支持 proto3 optional presence 以区分继承与覆盖 0")
	}

	previewReq := msgs.ByName("PreviewRechargePromoRequest")
	if previewReq == nil {
		t.Fatal("未找到 PreviewRechargePromoRequest")
	}
	clientIPFD := previewReq.Fields().ByName("client_ip")
	if clientIPFD == nil {
		t.Fatal("PreviewRechargePromoRequest 缺少 client_ip")
	}
	clientIPOpts, _ := proto.GetExtension(clientIPFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
	if clientIPOpts == nil || !clientIPOpts.GetServerInjected() {
		t.Fatal("PreviewRechargePromoRequest.client_ip 必须标注 server_injected=true")
	}

	// 验证响应消息不含 write_only 或 server_injected 字段。
	for i := 0; i < methods.Len(); i++ {
		out := methods.Get(i).Output()
		fields := out.Fields()
		for j := 0; j < fields.Len(); j++ {
			fd := fields.Get(j)
			fOpts, _ := proto.GetExtension(fd.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
			if fOpts != nil && (fOpts.GetWriteOnly() || fOpts.GetServerInjected()) {
				t.Fatalf("响应消息 %s.%s 禁止标注 write_only 或 server_injected", out.Name(), fd.Name())
			}
		}
	}

	// 验证写请求不包含服务端拥有身份字段。
	forbidden := map[string]bool{
		"tenant_id":   true,
		"actor_id":    true,
		"buyer_id":    true,
		"user_id":     true,
		"create_user": true,
		"create_dept": true,
		"create_time": true,
		"update_user": true,
		"update_time": true,
	}
	for _, rpcName := range []string{
		"SavePromoCampaign", "SetPromoCampaignState", "CreatePromoCodes",
		"RevokePromoBatch", "RevokePromoCode", "PreviewRechargePromo",
	} {
		in := service.Methods().ByName(protoreflect.Name(rpcName)).Input()
		for j := 0; j < in.Fields().Len(); j++ {
			fn := string(in.Fields().Get(j).Name())
			if forbidden[fn] {
				t.Fatalf("写请求 %s 不得接收服务端身份字段 %s", rpcName, fn)
			}
		}
	}
}

// TestPromoSettingsDefinitionAndDecimalPrecision 验证受管开关定义及金额/积分大整数字符串精度。
func TestPromoSettingsDefinitionAndDecimalPrecision(t *testing.T) {
	def := cv1.PromoRechargeEnabled
	if def.Key != "commerce.promo.recharge_enabled" ||
		def.Namespace != cv1.SettingsNamespace ||
		def.Type != settingsv1.ValueType_VALUE_TYPE_BOOL ||
		def.Scope != settingsv1.ScopeTenant ||
		def.DefaultReadMode != settingsv1.ReadMode_READ_MODE_AUTHORITATIVE ||
		def.ViewPermission != cv1.PermissionPromoView ||
		def.EditPermission != cv1.PermissionPromoEdit {
		t.Fatalf("PromoRechargeEnabled 受管开关契约不符合预期: %+v", def)
	}
	for _, perm := range []string{
		cv1.PermissionPromoView,
		cv1.PermissionPromoEdit,
		cv1.PermissionPromoCodeGenerate,
		cv1.PermissionPromoCodeExport,
	} {
		if !cv1.IsPromoPermission(perm) {
			t.Fatalf("IsPromoPermission 未识别 %s", perm)
		}
	}

	preview := &cv1.RechargePromoPreview{
		DisplayCode:        "VIP-2026",
		CampaignName:       "双十一充值活动",
		BenefitType:        "CASH_OFF",
		OriginalAmountFen:  "9007199254740993",
		DiscountAmountFen:  "9007199254740900",
		PayableAmountFen:   "93",
		MinPayableFen:      "100",
		CappedByMinPayable: true,
		BasePoints:         "9007199254740995",
		TierBonusPoints:    "500",
		PromoBonusPoints:   "1000",
		FinalPoints:        "9007199254742495",
		TierBonusStacked:   true,
		AllowEpay:          true,
	}
	raw, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(preview)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		"original_amount_fen", "discount_amount_fen", "payable_amount_fen", "min_payable_fen",
		"base_points", "tier_bonus_points", "promo_bonus_points", "final_points",
	} {
		if _, ok := decoded[key].(string); !ok {
			t.Fatalf("RechargePromoPreview.%s 丢失字符串精度契约", key)
		}
	}
	var restored cv1.RechargePromoPreview
	if err := protojson.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	if restored.GetOriginalAmountFen() != preview.GetOriginalAmountFen() ||
		restored.GetFinalPoints() != preview.GetFinalPoints() {
		t.Fatal("RechargePromoPreview 大整数往返发生精度损失")
	}
}
