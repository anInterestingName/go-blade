package settingsv1_test

import (
	"encoding/json"
	"slices"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestSettingsServiceContractExtension(t *testing.T) {
	svc := settingsv1.File_api_proto_settings_v1_settings_proto.Services().ByName("SettingsService")
	if svc == nil {
		t.Fatal("未找到 SettingsService 描述符")
	}

	// 验证全部 8 个 RPC 均已声明
	wantMethods := []string{
		"GetRuntimeSetting",
		"GetManagedSetting",
		"UpdateManagedSetting",
		"ListFeatureSettings",
		"GetSettingDoc",
		"UpdateSettingDoc",
		"GetRuntimeAuthSecurityPolicy",
		"GetPublicSiteConfig",
	}
	if svc.Methods().Len() != len(wantMethods) {
		t.Fatalf("SettingsService RPC 数量 = %d, want %d", svc.Methods().Len(), len(wantMethods))
	}

	getMethodOpts := func(name string) *bladev1.MethodOptions {
		t.Helper()
		m := svc.Methods().ByName(protoreflect.Name(name))
		if m == nil {
			t.Fatalf("缺少 RPC 方法 %s", name)
		}
		opts, ok := proto.GetExtension(m.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if !ok || opts == nil {
			t.Fatalf("RPC %s 缺少 blade.v1.method 选项", name)
		}
		return opts
	}

	// 1. GetRuntimeSetting 允许 auth / commerce / vpn
	rtOpts := getMethodOpts("GetRuntimeSetting")
	if !slices.Equal(rtOpts.GetRpc().GetCallers(), []string{"auth", "commerce", "vpn"}) {
		t.Fatalf("GetRuntimeSetting callers = %v, want [auth commerce vpn]", rtOpts.GetRpc().GetCallers())
	}

	// 2. GetRuntimeAuthSecurityPolicy 为纯内部 EITHER RPC，仅允许 auth
	secOpts := getMethodOpts("GetRuntimeAuthSecurityPolicy")
	if secOpts.GetHttp() != nil {
		t.Fatal("GetRuntimeAuthSecurityPolicy 不应暴露 HTTP 绑定")
	}
	if secOpts.GetRpc().GetIdentity() != bladev1.RpcIdentity_EITHER ||
		!slices.Equal(secOpts.GetRpc().GetCallers(), []string{"auth"}) ||
		secOpts.GetRpc().GetScope() != "blade.rpc.system.runtime-settings" {
		t.Fatalf("GetRuntimeAuthSecurityPolicy rpc 策略异常: %+v", secOpts.GetRpc())
	}

	// 3. ListFeatureSettings 声明式 GET /blade-settings/features
	listOpts := getMethodOpts("ListFeatureSettings")
	if listOpts.GetHttp().GetMethod() != "GET" ||
		listOpts.GetHttp().GetPath() != "/blade-settings/features" ||
		listOpts.GetHttp().GetCustomHandler() ||
		listOpts.GetHttp().GetRequestMode() != bladev1.RequestMode_QUERY ||
		listOpts.GetHttp().GetResponseMode() != bladev1.ResponseMode_PROTO_JSON ||
		listOpts.GetAuth().GetAccess() != bladev1.AccessLevel_AUTHENTICATED {
		t.Fatalf("ListFeatureSettings 契约选项不符合预期: %+v", listOpts)
	}

	// 4. GetSettingDoc / UpdateSettingDoc 声明式路径参数与分组精确权限
	getDocOpts := getMethodOpts("GetSettingDoc")
	if getDocOpts.GetHttp().GetMethod() != "GET" ||
		getDocOpts.GetHttp().GetPath() != "/blade-settings/doc/{group}" ||
		getDocOpts.GetHttp().GetCustomHandler() ||
		getDocOpts.GetAuth().GetAccess() != bladev1.AccessLevel_PERMISSION ||
		!getDocOpts.GetAuth().GetExactPermission() ||
		getDocOpts.GetAuth().GetPermissionMode() != bladev1.PermissionMode_ANY {
		t.Fatalf("GetSettingDoc 契约选项不符合预期: %+v", getDocOpts)
	}

	updDocOpts := getMethodOpts("UpdateSettingDoc")
	if updDocOpts.GetHttp().GetMethod() != "POST" ||
		updDocOpts.GetHttp().GetPath() != "/blade-settings/doc/{group}" ||
		updDocOpts.GetHttp().GetCustomHandler() ||
		updDocOpts.GetHttp().GetRequestMode() != bladev1.RequestMode_JSON_STRICT ||
		updDocOpts.GetHttp().GetResponseMode() != bladev1.ResponseMode_PROTO_JSON ||
		!updDocOpts.GetAuth().GetExactPermission() ||
		updDocOpts.GetRpc().GetRetryable() {
		t.Fatalf("UpdateSettingDoc 契约选项不符合预期: %+v", updDocOpts)
	}

	// 5. GetPublicSiteConfig 为 PUBLIC + OPTIONAL 租户 + EITHER 机器/用户兼容
	pubOpts := getMethodOpts("GetPublicSiteConfig")
	if pubOpts.GetHttp().GetMethod() != "GET" ||
		pubOpts.GetHttp().GetPath() != "/blade-system/public/site-config" ||
		pubOpts.GetHttp().GetCustomHandler() ||
		pubOpts.GetAuth().GetAccess() != bladev1.AccessLevel_PUBLIC ||
		pubOpts.GetAuth().GetTenantMode() != bladev1.TenantMode_OPTIONAL ||
		pubOpts.GetRpc().GetIdentity() != bladev1.RpcIdentity_EITHER {
		t.Fatalf("GetPublicSiteConfig 契约选项不符合预期: %+v", pubOpts)
	}

	// 6. GetManagedSetting / UpdateManagedSetting 增补 auth 与 features/item 绑定
	var getPaths, updPaths []string
	getManaged := getMethodOpts("GetManagedSetting")
	getPaths = append(getPaths, getManaged.GetHttp().GetPath())
	for _, b := range getManaged.GetHttp().GetAdditionalBindings() {
		getPaths = append(getPaths, b.GetPath())
	}
	if !slices.Contains(getPaths, "/blade-auth/settings/list") {
		t.Fatalf("GetManagedSetting 缺少 /blade-auth/settings/list 绑定: %v", getPaths)
	}

	updManaged := getMethodOpts("UpdateManagedSetting")
	updPaths = append(updPaths, updManaged.GetHttp().GetPath())
	for _, b := range updManaged.GetHttp().GetAdditionalBindings() {
		updPaths = append(updPaths, b.GetPath())
	}
	for _, wantPath := range []string{"/blade-auth/settings/item", "/blade-settings/features/item"} {
		if !slices.Contains(updPaths, wantPath) {
			t.Fatalf("UpdateManagedSetting 缺少 %s 绑定: %v", wantPath, updPaths)
		}
	}
}

func TestSettingDocAndPublicSiteConfigJSONEncoding(t *testing.T) {
	doc := &settingsv1.SettingDocRecord{
		Group:              "general",
		Source:             "tenant",
		Version:            3,
		UpdatedAt:          "2026-12-09T01:00:00Z",
		UpdatedBy:          1123598821738675201,
		CacheMaxAgeSeconds: 30,
		Payload: &settingsv1.SettingDocRecord_General{
			General: &settingsv1.GeneralSettingDoc{
				SiteName:      "Blade Cloud",
				LoginHeadline: "欢迎回来",
				Appearance: &settingsv1.AppearanceDefaults{
					Theme:        "light",
					ColorPrimary: "#2563EB",
					SidebarTheme: "auto",
					Layout:       "side",
					ContentWidth: "fluid",
					Tag:          true,
					Search:       true,
				},
			},
		},
	}

	raw, err := (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(doc)
	if err != nil {
		t.Fatalf("marshal SettingDocRecord failed: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal SettingDocRecord JSON failed: %v", err)
	}
	if decoded["updatedBy"] != "1123598821738675201" {
		t.Fatalf("updatedBy 丢失字符串精度: got %#v", decoded["updatedBy"])
	}
	if _, hasGeneral := decoded["general"]; !hasGeneral {
		t.Fatalf("缺少 general 载荷: %s", string(raw))
	}
	if _, hasLegal := decoded["legal"]; hasLegal {
		t.Fatalf("未设置的 oneof 分支 legal 不应序列化: %s", string(raw))
	}

	pub := &settingsv1.PublicSiteConfig{
		TenantId:      "000000",
		SiteName:      "Blade Cloud",
		LoginHeadline: "欢迎回来",
		Appearance:    doc.GetGeneral().GetAppearance(),
		Legal: &settingsv1.LegalSettingDoc{
			ShowLinks:                 true,
			RequireCheckboxOnRegister: true,
			Terms: &settingsv1.LegalDocumentItem{
				Mode:    "markdown",
				Title:   "服务协议",
				Version: "v1.0",
			},
		},
		DocVersions: &settingsv1.PublicSiteDocVersions{
			General: 3,
			Legal:   1,
		},
	}
	pubRaw, err := (protojson.MarshalOptions{EmitDefaultValues: true}).Marshal(pub)
	if err != nil {
		t.Fatalf("marshal PublicSiteConfig failed: %v", err)
	}
	var pubMap map[string]any
	if err := json.Unmarshal(pubRaw, &pubMap); err != nil {
		t.Fatalf("unmarshal PublicSiteConfig JSON failed: %v", err)
	}
	for _, field := range []string{"tenantId", "siteName", "loginHeadline", "appearance", "legal", "docVersions"} {
		if _, ok := pubMap[field]; !ok {
			t.Fatalf("PublicSiteConfig 缺少公开白名单字段 %q: %s", field, string(pubRaw))
		}
	}
}
