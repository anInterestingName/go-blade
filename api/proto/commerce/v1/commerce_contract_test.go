// Package commercev1_test 验证商城传输契约、HTTP 契约扩展和大整数精度的一致性。
package commercev1_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestHTTPContractCoversRPCs(t *testing.T) {
	svcDesc := commercev1.File_api_proto_commerce_v1_commerce_proto.Services().ByName("CommerceService")
	if svcDesc == nil {
		t.Fatal("未找到 CommerceService 服务描述")
	}
	svcOpts, ok := proto.GetExtension(svcDesc.Options(), bladev1.E_Service).(*bladev1.ServiceOptions)
	if !ok || svcOpts == nil {
		t.Fatal("CommerceService 缺少 blade.v1.service 契约选项")
	}
	if svcOpts.GetLogicalService() != "commerce" ||
		svcOpts.GetDefaultRpcScope() != "blade.rpc.commerce.access" ||
		svcOpts.GetDefaultRpcIdentity() != bladev1.RpcIdentity_USER ||
		!svcOpts.GetGatewayExposed() ||
		svcOpts.GetBackendAuthMode() != bladev1.BackendAuthMode_REALTIME_RESOLVE {
		t.Fatalf("CommerceService 服务级契约选项不符合预期: %+v", svcOpts)
	}
	profile := svcOpts.GetDefaultHttpProfile()
	if profile == nil || profile.GetTenantMode() != bladev1.TenantMode_COMMERCE_FIXED ||
		profile.GetErrorProfile() != bladev1.ErrorProfile_COMMERCE ||
		!profile.GetNoStore() || !profile.GetOmitAuditPayload() {
		t.Fatalf("CommerceService HTTP 治理默认值不符合预期: %+v", profile)
	}

	methods := svcDesc.Methods()
	if methods.Len() != 59 {
		t.Fatalf("CommerceService RPC 数量异常: got %d want 59", methods.Len())
	}

	seenHTTP := make(map[string]string, methods.Len())
	for i := 0; i < methods.Len(); i++ {
		m := methods.Get(i)
		mOpts, ok := proto.GetExtension(m.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if !ok || mOpts == nil || mOpts.GetHttp() == nil || mOpts.GetAuth() == nil {
			t.Fatalf("RPC %s 缺少 blade.v1.method.http 或 auth 选项", m.Name())
		}
		httpOpts := mOpts.GetHttp()
		authOpts := mOpts.GetAuth()
		key := httpOpts.GetMethod() + " " + httpOpts.GetPath()
		if prev, dup := seenHTTP[key]; dup {
			t.Fatalf("重复路由契约 %s: %s 与 %s", key, prev, m.Name())
		}
		seenHTTP[key] = string(m.Name())
		if !strings.HasPrefix(httpOpts.GetPath(), "/blade-commerce/") || (httpOpts.GetMethod() != "GET" && httpOpts.GetMethod() != "POST") {
			t.Fatalf("非法路由设计: %s -> %s", m.Name(), key)
		}
		if string(m.Name()) == "GetShopCover" {
			wantPerms := []string{
				commercev1.PermissionShopView,
				commercev1.PermissionCatalogView,
				commercev1.PermissionCatalogEdit,
				commercev1.PermissionOrderView,
				commercev1.PermissionMyOrders,
				commercev1.PermissionSettingsView,
			}
			if authOpts.GetAccess() != bladev1.AccessLevel_PERMISSION ||
				authOpts.GetPermissionMode() != bladev1.PermissionMode_ANY ||
				authOpts.GetExactPermission() ||
				!slices.Equal(authOpts.GetPermissions(), wantPerms) {
				t.Fatalf("RPC %s 多权限 ANY 授权策略不符合预期: %+v", m.Name(), authOpts)
			}
		} else if string(m.Name()) == "CancelMyVPNOrder" {
			wantPerms := []string{
				commercev1.PermissionMyOrders,
				commercev1.PermissionShopRedeem,
			}
			if authOpts.GetAccess() != bladev1.AccessLevel_PERMISSION ||
				authOpts.GetPermissionMode() != bladev1.PermissionMode_ANY ||
				authOpts.GetExactPermission() ||
				!slices.Equal(authOpts.GetPermissions(), wantPerms) {
				t.Fatalf("RPC %s 多权限 ANY 授权策略不符合预期: %+v", m.Name(), authOpts)
			}
		} else if authOpts.GetAccess() != bladev1.AccessLevel_PERMISSION || len(authOpts.GetPermissions()) != 1 {
			t.Fatalf("RPC %s 必须声明精确的 PERMISSION 授权策略", m.Name())
		}
		for _, perm := range authOpts.GetPermissions() {
			if !strings.HasPrefix(perm, "commerce:") {
				t.Fatalf("RPC %s 权限码缺少 commerce: 前缀: %s", m.Name(), perm)
			}
			if string(m.Name()) != "GetShopCover" && commercev1.IsSettingsPermission(perm) && !authOpts.GetExactPermission() {
				t.Fatalf("商城设置 RPC %s 必须启用 exact_permission", m.Name())
			}
		}
		perm := authOpts.GetPermissions()[0]
		if selfPerm := commercev1.SelfServicePermission("/commerce.v1.CommerceService/" + string(m.Name())); selfPerm != "" {
			if perm != selfPerm {
				t.Fatalf("个人商城 RPC %s 权限不一致: got %s want %s", m.Name(), perm, selfPerm)
			}
		}
		if string(m.Name()) == "AdjustPoints" && authOpts.GetTargetUserField() != "owner_id" {
			t.Fatalf("AdjustPoints 必须声明 auth.target_user_field=owner_id")
		}
		if !httpOpts.GetCustomHandler() && httpOpts.GetResponseMode() != bladev1.ResponseMode_VO_ADAPTER {
			t.Fatalf("CommerceService 非自定义处理器 RPC %s 应使用 VO_ADAPTER 响应模式", m.Name())
		}
	}

	// 验证敏感 write_only 字段契约。
	for _, tc := range []struct {
		msg   string
		field string
	}{
		{"OneStopSKUInput", "initial_cards"},
		{"SaveProductOneStopRequest", "initial_cards"},
		{"PreviewCardsRequest", "contents"},
		{"ImportCardsRequest", "contents"},
		{"LookupCardByContentRequest", "card_content"},
		{"UploadProductCoverRequest", "content"},
	} {
		msg := commercev1.File_api_proto_commerce_v1_commerce_proto.Messages().ByName(protoreflect.Name(tc.msg))
		if msg == nil {
			t.Fatalf("未找到消息 %s", tc.msg)
		}
		fd := msg.Fields().ByName(protoreflect.Name(tc.field))
		if fd == nil {
			t.Fatalf("未找到字段 %s.%s", tc.msg, tc.field)
		}
		fOpts, _ := proto.GetExtension(fd.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		if fOpts == nil || !fOpts.GetWriteOnly() {
			t.Fatalf("%s.%s 必须标注 write_only=true", tc.msg, tc.field)
		}
	}
}

func TestDecimalValuesRemainStrings(t *testing.T) {
	original := &commercev1.Entry{
		Id: "9007199254740993", AccountId: "9007199254740995",
		Delta: "-9007199254740993", BeforeValue: "9223372036854775807",
		AfterValue: "9214364837600034814", AccountRevision: "9007199254740997",
	}
	raw, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"id", "account_id", "delta", "before_value", "after_value", "account_revision"} {
		if _, ok := decoded[name].(string); !ok {
			t.Fatalf("%s丢失字符串精度契约", name)
		}
	}
	var restored commercev1.Entry
	if err := protojson.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	if restored.GetId() != original.GetId() || restored.GetDelta() != original.GetDelta() || restored.GetBeforeValue() != original.GetBeforeValue() {
		t.Fatal("大整数往返发生精度损失")
	}

	marshaler := protojson.MarshalOptions{UseProtoNames: true}

	product := &commercev1.Product{
		Id:                  "9007199254740993",
		MinPointsPrice:      "9007199254740995",
		MaxPointsPrice:      "9223372036854775807",
		AvailableStockTotal: "9007199254740999",
	}
	productRaw, err := marshaler.Marshal(product)
	if err != nil {
		t.Fatal(err)
	}
	var productDecoded map[string]any
	if err := json.Unmarshal(productRaw, &productDecoded); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"id", "min_points_price", "max_points_price", "available_stock_total"} {
		if _, ok := productDecoded[name].(string); !ok {
			t.Fatalf("Product.%s丢失字符串精度契约", name)
		}
	}
	var productRestored commercev1.Product
	if err := protojson.Unmarshal(productRaw, &productRestored); err != nil {
		t.Fatal(err)
	}
	if productRestored.GetAvailableStockTotal() != product.GetAvailableStockTotal() ||
		productRestored.GetMinPointsPrice() != product.GetMinPointsPrice() ||
		productRestored.GetMaxPointsPrice() != product.GetMaxPointsPrice() {
		t.Fatal("Product大整数往返发生精度损失")
	}

	oneStop := &commercev1.SaveProductOneStopRequest{
		Skus: []*commercev1.OneStopSKUInput{
			{
				Id:                   "9007199254740993",
				LockVersion:          "9007199254740995",
				PointsPrice:          "9223372036854775807",
				EntitlementVersionId: "9007199254740997",
				AttachId:             "9007199254740999",
			},
		},
	}
	oneStopRaw, err := marshaler.Marshal(oneStop)
	if err != nil {
		t.Fatal(err)
	}
	var oneStopDecoded map[string]any
	if err := json.Unmarshal(oneStopRaw, &oneStopDecoded); err != nil {
		t.Fatal(err)
	}
	skusRaw, ok := oneStopDecoded["skus"].([]any)
	if !ok || len(skusRaw) != 1 {
		t.Fatalf("OneStopSKUInput序列化结构异常: %T", oneStopDecoded["skus"])
	}
	skuMap, ok := skusRaw[0].(map[string]any)
	if !ok {
		t.Fatalf("OneStopSKUInput元素结构异常: %T", skusRaw[0])
	}
	for _, name := range []string{"id", "lock_version", "points_price", "entitlement_version_id", "attach_id"} {
		if _, ok := skuMap[name].(string); !ok {
			t.Fatalf("OneStopSKUInput.%s丢失字符串精度契约", name)
		}
	}
	var oneStopRestored commercev1.SaveProductOneStopRequest
	if err := protojson.Unmarshal(oneStopRaw, &oneStopRestored); err != nil {
		t.Fatal(err)
	}
	if got := oneStopRestored.GetSkus()[0]; got.GetId() != "9007199254740993" ||
		got.GetLockVersion() != "9007199254740995" ||
		got.GetPointsPrice() != "9223372036854775807" ||
		got.GetEntitlementVersionId() != "9007199254740997" ||
		got.GetAttachId() != "9007199254740999" {
		t.Fatal("OneStopSKUInput大整数往返发生精度损失")
	}

	batchMove := &commercev1.BatchMoveProductCategoryRequest{
		CategoryId: "9007199254740993",
		Items: []*commercev1.BatchVersionedItem{
			{Id: "9007199254740995", LockVersion: "9007199254740997"},
		},
	}
	batchRaw, err := marshaler.Marshal(batchMove)
	if err != nil {
		t.Fatal(err)
	}
	var batchDecoded map[string]any
	if err := json.Unmarshal(batchRaw, &batchDecoded); err != nil {
		t.Fatal(err)
	}
	if _, ok := batchDecoded["category_id"].(string); !ok {
		t.Fatal("BatchMoveProductCategoryRequest.category_id丢失字符串精度契约")
	}
	itemsRaw, ok := batchDecoded["items"].([]any)
	if !ok || len(itemsRaw) != 1 {
		t.Fatalf("BatchVersionedItem序列化结构异常: %T", batchDecoded["items"])
	}
	itemMap, ok := itemsRaw[0].(map[string]any)
	if !ok {
		t.Fatalf("BatchVersionedItem元素结构异常: %T", itemsRaw[0])
	}
	for _, name := range []string{"id", "lock_version"} {
		if _, ok := itemMap[name].(string); !ok {
			t.Fatalf("BatchVersionedItem.%s丢失字符串精度契约", name)
		}
	}
	var batchRestored commercev1.BatchMoveProductCategoryRequest
	if err := protojson.Unmarshal(batchRaw, &batchRestored); err != nil {
		t.Fatal(err)
	}
	if batchRestored.GetCategoryId() != "9007199254740993" ||
		batchRestored.GetItems()[0].GetId() != "9007199254740995" ||
		batchRestored.GetItems()[0].GetLockVersion() != "9007199254740997" {
		t.Fatal("BatchMoveProductCategoryRequest大整数往返发生精度损失")
	}
}

func TestWriteRequestsExcludeServerOwnedIdentity(t *testing.T) {
	methods := commercev1.File_api_proto_commerce_v1_commerce_proto.Services().ByName("CommerceService").Methods()
	forbidden := map[string]bool{
		"tenant_id":   true,
		"actor_id":    true,
		"buyer_id":    true,
		"create_user": true,
		"create_dept": true,
		"create_time": true,
		"update_user": true,
		"update_time": true,
	}
	var checkMessage func(path string, msg protoreflect.MessageDescriptor, visited map[protoreflect.FullName]bool)
	checkMessage = func(path string, msg protoreflect.MessageDescriptor, visited map[protoreflect.FullName]bool) {
		if msg == nil || visited[msg.FullName()] {
			return
		}
		visited[msg.FullName()] = true
		defer delete(visited, msg.FullName())

		fields := msg.Fields()
		for i := 0; i < fields.Len(); i++ {
			fd := fields.Get(i)
			fieldName := string(fd.Name())
			if forbidden[fieldName] {
				t.Fatalf("%s不得接收服务端身份字段%s", path, fieldName)
			}
			fieldPath := path + "." + fieldName
			if fd.IsMap() {
				if fd.MapValue().Kind() == protoreflect.MessageKind {
					checkMessage(fieldPath, fd.MapValue().Message(), visited)
				}
				continue
			}
			if fd.Kind() == protoreflect.MessageKind {
				checkMessage(fieldPath, fd.Message(), visited)
			}
		}
	}

	for _, rpc := range []string{
		"PreviewShopPurchase", "Redeem", "AdjustPoints", "ReverseEntry", "ImportCards",
		"SaveCategory", "SaveProduct", "SaveSKU", "BindFile",
		"SaveProductOneStop", "DuplicateProduct", "SaveShopPolicy", "SaveShopStockDisplayPolicy", "SaveShopShelfDisplayPolicy", "UploadProductCover", "GetShopCover",
		"BatchSetProductStatus", "BatchMoveProductCategory", "BatchDeleteProducts",
		"LookupCardByContent", "BatchSetCardStatus", "BatchDeleteCards", "BatchOperateCardsByScope", "TransferCards",
	} {
		method := methods.ByName(protoreflect.Name(rpc))
		if method == nil {
			t.Fatalf("未找到RPC定义：%s", rpc)
		}
		checkMessage(rpc, method.Input(), map[protoreflect.FullName]bool{})
	}
}

func TestStockDisplayPolicyContract(t *testing.T) {
	file := commercev1.File_api_proto_commerce_v1_commerce_proto
	svcDesc := file.Services().ByName("CommerceService")
	if svcDesc == nil {
		t.Fatal("未找到 CommerceService 服务描述")
	}

	method := svcDesc.Methods().ByName("SaveShopStockDisplayPolicy")
	if method == nil {
		t.Fatal("未找到 SaveShopStockDisplayPolicy RPC 定义")
	}
	if method.Input().Name() != "SaveShopStockDisplayPolicyRequest" || method.Output().Name() != "ShopPolicy" {
		t.Fatalf("SaveShopStockDisplayPolicy 输入输出类型不符合预期: %s -> %s", method.Input().Name(), method.Output().Name())
	}
	mOpts, ok := proto.GetExtension(method.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	if !ok || mOpts == nil || mOpts.GetHttp() == nil || mOpts.GetAuth() == nil {
		t.Fatal("SaveShopStockDisplayPolicy 缺少 blade.v1.method 契约选项")
	}
	httpOpts := mOpts.GetHttp()
	if httpOpts.GetMethod() != "POST" ||
		httpOpts.GetPath() != "/blade-commerce/settings/stock-display" ||
		httpOpts.GetRequestMode() != bladev1.RequestMode_JSON_STRICT ||
		httpOpts.GetResponseMode() != bladev1.ResponseMode_VO_ADAPTER ||
		httpOpts.GetMaxBodyBytes() != 16384 ||
		httpOpts.GetCustomHandler() {
		t.Fatalf("SaveShopStockDisplayPolicy HTTP 契约不符合预期: %+v", httpOpts)
	}
	authOpts := mOpts.GetAuth()
	if authOpts.GetAccess() != bladev1.AccessLevel_PERMISSION ||
		len(authOpts.GetPermissions()) != 1 ||
		authOpts.GetPermissions()[0] != commercev1.PermissionSettingsEdit ||
		!authOpts.GetExactPermission() {
		t.Fatalf("SaveShopStockDisplayPolicy 授权契约不符合预期: %+v", authOpts)
	}

	assertField := func(msgName string, num protoreflect.FieldNumber, name string, kind protoreflect.Kind) protoreflect.FieldDescriptor {
		t.Helper()
		msg := file.Messages().ByName(protoreflect.Name(msgName))
		if msg == nil {
			t.Fatalf("未找到消息 %s", msgName)
		}
		fd := msg.Fields().ByNumber(num)
		if fd == nil {
			t.Fatalf("%s 缺少字段编号 %d", msgName, num)
		}
		if string(fd.Name()) != name || fd.Kind() != kind {
			t.Fatalf("%s 字段 #%d 不符合预期: got %s (%s) want %s (%s)", msgName, num, fd.Name(), fd.Kind(), name, kind)
		}
		return fd
	}

	assertField("ShopPolicy", 4, "stock_display_mode", protoreflect.StringKind)
	assertField("ShopPolicy", 5, "low_stock_threshold", protoreflect.Int32Kind)

	modeFD := assertField("SaveShopStockDisplayPolicyRequest", 1, "stock_display_mode", protoreflect.StringKind)
	thresholdFD := assertField("SaveShopStockDisplayPolicyRequest", 2, "low_stock_threshold", protoreflect.Int32Kind)
	lockFD := assertField("SaveShopStockDisplayPolicyRequest", 3, "lock_version", protoreflect.StringKind)

	if opts, _ := proto.GetExtension(modeFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions); opts == nil || !opts.GetRequired() {
		t.Fatal("SaveShopStockDisplayPolicyRequest.stock_display_mode 必须标注 required=true")
	}
	if opts, _ := proto.GetExtension(thresholdFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions); opts == nil || !opts.GetRequired() {
		t.Fatal("SaveShopStockDisplayPolicyRequest.low_stock_threshold 必须标注 required=true")
	}
	if opts, _ := proto.GetExtension(lockFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions); opts == nil || !opts.GetIdString() || opts.GetRequired() {
		t.Fatal("SaveShopStockDisplayPolicyRequest.lock_version 必须标注 id_string=true 且非必填")
	}

	assertField("SKU", 17, "stock_status", protoreflect.StringKind)
	assertField("SKU", 18, "stock_display_mode", protoreflect.StringKind)

	assertField("Entry", 13, "order_id", protoreflect.StringKind)
	assertField("EntryListRequest", 5, "include_direct_pass_through", protoreflect.BoolKind)
	assertField("EntryListRequest", 6, "direction", protoreflect.StringKind)
	assertField("Order", 24, "balance_points", protoreflect.StringKind)
	assertField("Order", 25, "cash_points", protoreflect.StringKind)
	assertField("Order", 26, "cash_amount_fen", protoreflect.StringKind)
	assertField("Order", 27, "cash_method", protoreflect.StringKind)
	assertField("Order", 28, "direct_purchase_id", protoreflect.StringKind)
	assertField("Order", 29, "recharge_id", protoreflect.StringKind)
	assertField("Order", 30, "product_id", protoreflect.StringKind)
	assertField("Order", 31, "sku_id", protoreflect.StringKind)
	assertField("OrderListRequest", 9, "settlement_method", protoreflect.StringKind)

	marshaler := protojson.MarshalOptions{UseProtoNames: true}
	req := &commercev1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode:  "level",
		LowStockThreshold: 12,
		LockVersion:       "9007199254740993",
	}
	reqRaw, err := marshaler.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var reqDecoded map[string]any
	if err := json.Unmarshal(reqRaw, &reqDecoded); err != nil {
		t.Fatal(err)
	}
	if reqDecoded["stock_display_mode"] != "level" || reqDecoded["low_stock_threshold"] != float64(12) {
		t.Fatalf("SaveShopStockDisplayPolicyRequest JSON 字段异常: %v", reqDecoded)
	}
	if lv, ok := reqDecoded["lock_version"].(string); !ok || lv != "9007199254740993" {
		t.Fatalf("SaveShopStockDisplayPolicyRequest.lock_version 丢失字符串精度契约: %v", reqDecoded["lock_version"])
	}

	policy := &commercev1.ShopPolicy{
		DefaultExchangeNotice:   "自定义须知",
		LockVersion:             "9007199254740995",
		EffectiveExchangeNotice: "自定义须知",
		StockDisplayMode:        "level",
		LowStockThreshold:       10,
	}
	policyRaw, err := marshaler.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	var policyRestored commercev1.ShopPolicy
	if err := protojson.Unmarshal(policyRaw, &policyRestored); err != nil {
		t.Fatal(err)
	}
	if policyRestored.GetStockDisplayMode() != "level" ||
		policyRestored.GetLowStockThreshold() != 10 ||
		policyRestored.GetLockVersion() != "9007199254740995" {
		t.Fatalf("ShopPolicy 往返序列化结果异常: %+v", &policyRestored)
	}

	sku := &commercev1.SKU{
		Id:               "9007199254740993",
		StockStatus:      "LOW",
		StockDisplayMode: "level",
	}
	skuRaw, err := marshaler.Marshal(sku)
	if err != nil {
		t.Fatal(err)
	}
	var skuDecoded map[string]any
	if err := json.Unmarshal(skuRaw, &skuDecoded); err != nil {
		t.Fatal(err)
	}
	if skuDecoded["stock_status"] != "LOW" || skuDecoded["stock_display_mode"] != "level" {
		t.Fatalf("SKU 新增库存展示 JSON 字段异常: %v", skuDecoded)
	}
}

func TestCardDeliveryV2Contract(t *testing.T) {
	file := commercev1.File_api_proto_commerce_v1_commerce_proto
	svcDesc := file.Services().ByName("CommerceService")
	if svcDesc == nil {
		t.Fatal("未找到 CommerceService 服务描述")
	}

	assertField := func(msgName string, num protoreflect.FieldNumber, name string, kind protoreflect.Kind) protoreflect.FieldDescriptor {
		t.Helper()
		msg := file.Messages().ByName(protoreflect.Name(msgName))
		if msg == nil {
			t.Fatalf("未找到消息 %s", msgName)
		}
		fd := msg.Fields().ByNumber(num)
		if fd == nil {
			t.Fatalf("%s 缺少字段编号 %d", msgName, num)
		}
		if string(fd.Name()) != name || fd.Kind() != kind {
			t.Fatalf("%s 字段 #%d 不符合预期: got %s (%s) want %s (%s)", msgName, num, fd.Name(), fd.Kind(), name, kind)
		}
		return fd
	}

	// 验证 refundable 严格保留在商品级，SKU 相关契约不得包含 refundable。
	for _, skuMsgName := range []string{"SKU", "SaveSKURequest", "OneStopSKUInput"} {
		msg := file.Messages().ByName(protoreflect.Name(skuMsgName))
		if msg == nil {
			t.Fatalf("未找到消息 %s", skuMsgName)
		}
		if msg.Fields().ByName("refundable") != nil {
			t.Fatalf("%s 不得包含 SKU 级 refundable 覆写字段", skuMsgName)
		}
	}

	assertField("CardFormatField", 1, "label", protoreflect.StringKind)
	assertField("CardFormatField", 2, "required", protoreflect.BoolKind)
	assertField("CardFormatField", 3, "sensitive", protoreflect.BoolKind)
	assertField("CardFormat", 1, "mode", protoreflect.StringKind)
	assertField("CardFormat", 2, "delimiter", protoreflect.StringKind)
	assertField("CardFormat", 3, "fields", protoreflect.MessageKind)

	assertField("Product", 32, "card_format", protoreflect.MessageKind)
	assertField("SaveProductRequest", 17, "card_format", protoreflect.MessageKind)
	assertField("SaveProductOneStopRequest", 26, "card_format", protoreflect.MessageKind)
	assertField("OrderItem", 15, "card_format", protoreflect.MessageKind)

	for _, tc := range []struct {
		msg   string
		start protoreflect.FieldNumber
	}{
		{"OneStopSKUInput", 12},
		{"SaveSKURequest", 11},
		{"SKU", 19},
	} {
		assertField(tc.msg, tc.start, "usage_button_text", protoreflect.StringKind)
		assertField(tc.msg, tc.start+1, "redeem_url", protoreflect.StringKind)
		assertField(tc.msg, tc.start+2, "usage_guide_mode", protoreflect.StringKind)
		assertField(tc.msg, tc.start+3, "usage_guide", protoreflect.StringKind)
		assertField(tc.msg, tc.start+4, "notice_mode", protoreflect.StringKind)
		assertField(tc.msg, tc.start+5, "exchange_notice", protoreflect.StringKind)
		assertField(tc.msg, tc.start+6, "card_format_mode", protoreflect.StringKind)
		assertField(tc.msg, tc.start+7, "card_format", protoreflect.MessageKind)
	}
	assertField("SKU", 27, "effective_usage_button_text", protoreflect.StringKind)
	assertField("SKU", 28, "effective_redeem_url", protoreflect.StringKind)
	assertField("SKU", 29, "effective_usage_guide", protoreflect.StringKind)
	assertField("SKU", 30, "effective_exchange_notice", protoreflect.StringKind)
	assertField("SKU", 31, "effective_card_format", protoreflect.MessageKind)

	assertField("InventoryListRequest", 6, "product_id", protoreflect.StringKind)
	assertField("InventoryListRequest", 7, "order_no", protoreflect.StringKind)
	assertField("InventoryListRequest", 8, "from_time", protoreflect.StringKind)
	assertField("InventoryListRequest", 9, "to_time", protoreflect.StringKind)

	assertField("CardSummary", 7, "product_id", protoreflect.StringKind)
	assertField("CardSummary", 8, "product_name", protoreflect.StringKind)
	assertField("CardSummary", 9, "sku_name", protoreflect.StringKind)
	assertField("CardSummary", 10, "sku_code", protoreflect.StringKind)
	assertField("CardSummary", 11, "batch_source_name", protoreflect.StringKind)
	assertField("CardSummary", 12, "order_id", protoreflect.StringKind)
	assertField("CardSummary", 13, "order_no", protoreflect.StringKind)
	assertField("CardSummary", 14, "create_time", protoreflect.StringKind)
	assertField("CardSummary", 15, "sold_time", protoreflect.StringKind)

	assertField("CardStatusCounts", 1, "all", protoreflect.Int64Kind)
	assertField("CardStatusCounts", 2, "available", protoreflect.Int64Kind)
	assertField("CardStatusCounts", 3, "sold", protoreflect.Int64Kind)
	assertField("CardStatusCounts", 4, "disabled", protoreflect.Int64Kind)
	assertField("CardList", 5, "status_counts", protoreflect.MessageKind)

	assertField("BatchSummary", 6, "product_id", protoreflect.StringKind)
	assertField("BatchSummary", 7, "product_name", protoreflect.StringKind)
	assertField("BatchSummary", 8, "sku_name", protoreflect.StringKind)
	assertField("BatchSummary", 9, "sku_code", protoreflect.StringKind)
	assertField("BatchSummary", 10, "available_count", protoreflect.Int64Kind)
	assertField("BatchSummary", 11, "sold_count", protoreflect.Int64Kind)
	assertField("BatchSummary", 12, "disabled_count", protoreflect.Int64Kind)

	assertField("PreviewCardsRequest", 4, "skip_duplicates", protoreflect.BoolKind)
	strictPreviewFD := assertField("PreviewCardsRequest", 5, "strict_format", protoreflect.BoolKind)
	if !strictPreviewFD.HasPresence() {
		t.Fatal("PreviewCardsRequest.strict_format 必须为 optional bool 以支持缺省默认 true")
	}
	assertField("CardPreview", 6, "accepted_count", protoreflect.Int32Kind)
	assertField("CardPreview", 7, "skipped_duplicate_count", protoreflect.Int32Kind)
	assertField("CardPreview", 8, "skipped_exists_count", protoreflect.Int32Kind)
	assertField("CardPreview", 9, "relaxed_fallback_count", protoreflect.Int32Kind)
	assertField("ImportCardsRequest", 6, "skip_duplicates", protoreflect.BoolKind)
	strictImportFD := assertField("ImportCardsRequest", 7, "strict_format", protoreflect.BoolKind)
	if !strictImportFD.HasPresence() {
		t.Fatal("ImportCardsRequest.strict_format 必须为 optional bool 以支持缺省默认 true")
	}

	for _, rpcSpec := range []struct {
		name       string
		httpMethod string
		path       string
		reqMode    bladev1.RequestMode
		perm       string
		idempotent bladev1.IdempotentMode
	}{
		{"ListInventorySKUOptions", "GET", "/blade-commerce/inventory/sku-options", bladev1.RequestMode_QUERY, commercev1.PermissionInventoryView, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		{"LookupCardByContent", "POST", "/blade-commerce/inventory/card/lookup", bladev1.RequestMode_JSON_STRICT, commercev1.PermissionInventoryView, bladev1.IdempotentMode_BYPASS_REPLAY},
		{"BatchSetCardStatus", "POST", "/blade-commerce/inventory/card/batch-status", bladev1.RequestMode_JSON_STRICT, commercev1.PermissionInventoryEdit, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		{"BatchDeleteCards", "POST", "/blade-commerce/inventory/card/batch-delete", bladev1.RequestMode_JSON_STRICT, commercev1.PermissionInventoryEdit, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		{"BatchOperateCardsByScope", "POST", "/blade-commerce/inventory/card/scope-action", bladev1.RequestMode_JSON_STRICT, commercev1.PermissionInventoryEdit, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
		{"TransferCards", "POST", "/blade-commerce/inventory/card/transfer", bladev1.RequestMode_JSON_STRICT, commercev1.PermissionInventoryEdit, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED},
	} {
		m := svcDesc.Methods().ByName(protoreflect.Name(rpcSpec.name))
		if m == nil {
			t.Fatalf("未找到 RPC %s", rpcSpec.name)
		}
		mOpts, _ := proto.GetExtension(m.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if mOpts == nil || mOpts.GetHttp() == nil || mOpts.GetAuth() == nil {
			t.Fatalf("RPC %s 缺少契约选项", rpcSpec.name)
		}
		h := mOpts.GetHttp()
		if h.GetMethod() != rpcSpec.httpMethod || h.GetPath() != rpcSpec.path || h.GetRequestMode() != rpcSpec.reqMode || h.GetResponseMode() != bladev1.ResponseMode_VO_ADAPTER || h.GetIdempotentMode() != rpcSpec.idempotent {
			t.Fatalf("RPC %s HTTP 契约不符合预期: %+v", rpcSpec.name, h)
		}
		a := mOpts.GetAuth()
		if len(a.GetPermissions()) != 1 || a.GetPermissions()[0] != rpcSpec.perm {
			t.Fatalf("RPC %s 权限不符合预期: %+v", rpcSpec.name, a)
		}
	}

	assertField("InventorySKUOption", 18, "has_custom_format", protoreflect.BoolKind)
	assertField("InventorySKUOptions", 8, "zero_stock_skus", protoreflect.Int64Kind)
	assertField("InventorySKUOptions", 9, "low_stock_skus", protoreflect.Int64Kind)
	assertField("BatchCardOperationResult", 8, "skipped_ids", protoreflect.StringKind)
	assertField("BatchCardOperationResult", 9, "target_sku_id", protoreflect.StringKind)
	assertField("BatchCardOperationResult", 10, "source_name", protoreflect.StringKind)

	marshaler := protojson.MarshalOptions{UseProtoNames: true}
	batchRes := &commercev1.BatchCardOperationResult{
		SucceededCount:   2,
		SkippedCount:     1,
		SkippedSoldCount: 1,
		SucceededIds:     []string{"9007199254740993", "9007199254740995"},
		SkippedIds:       []string{"9007199254740997"},
		TransferBatchId:  "9007199254740999",
		TargetSkuId:      "9007199254741001",
		SourceName:       "跨规格转移-20261206",
		Failures: []*commercev1.BatchCardFailure{
			{Id: "9007199254740997", Code: "ALREADY_SOLD", Message: "已售卡密不可变更"},
		},
	}
	raw, err := marshaler.Marshal(batchRes)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["transfer_batch_id"] != "9007199254740999" || decoded["target_sku_id"] != "9007199254741001" {
		t.Fatalf("BatchCardOperationResult ID 字段丢失字符串精度: %v", decoded)
	}
}

func TestSKUCoverAndShelfDisplayContract(t *testing.T) {
	file := commercev1.File_api_proto_commerce_v1_commerce_proto
	svcDesc := file.Services().ByName("CommerceService")
	if svcDesc == nil {
		t.Fatal("未找到 CommerceService 服务描述")
	}

	method := svcDesc.Methods().ByName("SaveShopShelfDisplayPolicy")
	if method == nil {
		t.Fatal("未找到 SaveShopShelfDisplayPolicy RPC 定义")
	}
	if method.Input().Name() != "SaveShopShelfDisplayPolicyRequest" || method.Output().Name() != "ShopPolicy" {
		t.Fatalf("SaveShopShelfDisplayPolicy 输入输出类型不符合预期: %s -> %s", method.Input().Name(), method.Output().Name())
	}
	mOpts, ok := proto.GetExtension(method.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
	if !ok || mOpts == nil || mOpts.GetHttp() == nil || mOpts.GetAuth() == nil {
		t.Fatal("SaveShopShelfDisplayPolicy 缺少 blade.v1.method 契约选项")
	}
	httpOpts := mOpts.GetHttp()
	if httpOpts.GetMethod() != "POST" ||
		httpOpts.GetPath() != "/blade-commerce/settings/shelf-display" ||
		httpOpts.GetRequestMode() != bladev1.RequestMode_JSON_STRICT ||
		httpOpts.GetResponseMode() != bladev1.ResponseMode_VO_ADAPTER ||
		httpOpts.GetMaxBodyBytes() != 16384 ||
		httpOpts.GetCustomHandler() {
		t.Fatalf("SaveShopShelfDisplayPolicy HTTP 契约不符合预期: %+v", httpOpts)
	}
	authOpts := mOpts.GetAuth()
	if authOpts.GetAccess() != bladev1.AccessLevel_PERMISSION ||
		len(authOpts.GetPermissions()) != 1 ||
		authOpts.GetPermissions()[0] != commercev1.PermissionSettingsEdit ||
		!authOpts.GetExactPermission() {
		t.Fatalf("SaveShopShelfDisplayPolicy 授权契约不符合预期: %+v", authOpts)
	}

	assertField := func(msgName string, num protoreflect.FieldNumber, name string, kind protoreflect.Kind) protoreflect.FieldDescriptor {
		t.Helper()
		msg := file.Messages().ByName(protoreflect.Name(msgName))
		if msg == nil {
			t.Fatalf("未找到消息 %s", msgName)
		}
		fd := msg.Fields().ByNumber(num)
		if fd == nil {
			t.Fatalf("%s 缺少字段编号 %d", msgName, num)
		}
		if string(fd.Name()) != name || fd.Kind() != kind {
			t.Fatalf("%s 字段 #%d 不符合预期: got %s (%s) want %s (%s)", msgName, num, fd.Name(), fd.Kind(), name, kind)
		}
		return fd
	}

	oneStopCoverFD := assertField("OneStopSKUInput", 20, "cover_attach_id", protoreflect.StringKind)
	if opts, _ := proto.GetExtension(oneStopCoverFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions); opts == nil || !opts.GetIdString() || opts.GetRequired() {
		t.Fatal("OneStopSKUInput.cover_attach_id 必须标注 id_string=true 且非必填")
	}

	saveSKUCoverFD := assertField("SaveSKURequest", 19, "cover_attach_id", protoreflect.StringKind)
	if opts, _ := proto.GetExtension(saveSKUCoverFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions); opts == nil || !opts.GetIdString() || opts.GetRequired() {
		t.Fatal("SaveSKURequest.cover_attach_id 必须标注 id_string=true 且非必填")
	}

	assertField("SKU", 32, "cover_attach_id", protoreflect.StringKind)
	assertField("SKU", 33, "cover_url", protoreflect.StringKind)
	assertField("SKU", 34, "effective_cover_url", protoreflect.StringKind)

	assertField("ShopPolicy", 6, "shelf_display_mode", protoreflect.StringKind)

	modeFD := assertField("SaveShopShelfDisplayPolicyRequest", 1, "shelf_display_mode", protoreflect.StringKind)
	lockFD := assertField("SaveShopShelfDisplayPolicyRequest", 2, "lock_version", protoreflect.StringKind)
	if opts, _ := proto.GetExtension(modeFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions); opts == nil || !opts.GetRequired() {
		t.Fatal("SaveShopShelfDisplayPolicyRequest.shelf_display_mode 必须标注 required=true")
	}
	if opts, _ := proto.GetExtension(lockFD.Options(), bladev1.E_Field).(*bladev1.FieldOptions); opts == nil || !opts.GetIdString() || opts.GetRequired() {
		t.Fatal("SaveShopShelfDisplayPolicyRequest.lock_version 必须标注 id_string=true 且非必填")
	}

	assertField("Order", 32, "cover_url", protoreflect.StringKind)
	assertField("OrderItem", 16, "cover_url", protoreflect.StringKind)

	marshaler := protojson.MarshalOptions{UseProtoNames: true}
	req := &commercev1.SaveShopShelfDisplayPolicyRequest{
		ShelfDisplayMode: "grouped",
		LockVersion:      "9007199254740993",
	}
	reqRaw, err := marshaler.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var reqDecoded map[string]any
	if err := json.Unmarshal(reqRaw, &reqDecoded); err != nil {
		t.Fatal(err)
	}
	if reqDecoded["shelf_display_mode"] != "grouped" {
		t.Fatalf("SaveShopShelfDisplayPolicyRequest JSON 字段异常: %v", reqDecoded)
	}
	if lv, ok := reqDecoded["lock_version"].(string); !ok || lv != "9007199254740993" {
		t.Fatalf("SaveShopShelfDisplayPolicyRequest.lock_version 丢失字符串精度契约: %v", reqDecoded["lock_version"])
	}

	sku := &commercev1.SKU{
		Id:                "9007199254740993",
		CoverAttachId:     "9007199254740995",
		CoverUrl:          "/blade-commerce/shop/cover?id=9007199254740995",
		EffectiveCoverUrl: "/blade-commerce/shop/cover?id=9007199254740995",
	}
	skuRaw, err := marshaler.Marshal(sku)
	if err != nil {
		t.Fatal(err)
	}
	var skuDecoded map[string]any
	if err := json.Unmarshal(skuRaw, &skuDecoded); err != nil {
		t.Fatal(err)
	}
	if skuDecoded["cover_attach_id"] != "9007199254740995" ||
		skuDecoded["cover_url"] != "/blade-commerce/shop/cover?id=9007199254740995" ||
		skuDecoded["effective_cover_url"] != "/blade-commerce/shop/cover?id=9007199254740995" {
		t.Fatalf("SKU 封面 JSON 字段异常: %v", skuDecoded)
	}

	policy := &commercev1.ShopPolicy{
		LockVersion:      "9007199254740997",
		ShelfDisplayMode: "grouped",
	}
	policyRaw, err := marshaler.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	var policyRestored commercev1.ShopPolicy
	if err := protojson.Unmarshal(policyRaw, &policyRestored); err != nil {
		t.Fatal(err)
	}
	if policyRestored.GetShelfDisplayMode() != "grouped" || policyRestored.GetLockVersion() != "9007199254740997" {
		t.Fatalf("ShopPolicy 货架展示策略往返序列化异常: %+v", &policyRestored)
	}
}
