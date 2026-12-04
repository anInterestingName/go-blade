package contract_test

import (
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"gopkg.in/yaml.v3"
)

type parsedOpenAPIDoc struct {
	OpenAPI    string                               `yaml:"openapi"`
	Info       map[string]any                       `yaml:"info"`
	Servers    []map[string]any                     `yaml:"servers"`
	Tags       []map[string]any                     `yaml:"tags"`
	Security   []map[string]any                     `yaml:"security"`
	Components parsedOpenAPIComponents              `yaml:"components"`
	Paths      map[string]map[string]map[string]any `yaml:"paths"`
}

type parsedOpenAPIComponents struct {
	SecuritySchemes map[string]map[string]any `yaml:"securitySchemes"`
	Parameters      map[string]map[string]any `yaml:"parameters"`
	Schemas         map[string]map[string]any `yaml:"schemas"`
}

func assertAllOpenAPIRefsResolve(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal(raw, &doc))

	var visit func(any)
	visit = func(val any) {
		switch node := val.(type) {
		case map[string]any:
			if ref, ok := node["$ref"].(string); ok {
				require.True(t, strings.HasPrefix(ref, "#/"), "unexpected non-local $ref %q", ref)
				var target any = doc
				for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
					m, ok := target.(map[string]any)
					require.True(t, ok, "invalid $ref target parent for %s", ref)
					part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
					next, exists := m[part]
					require.True(t, exists, "missing $ref target %s", ref)
					target = next
				}
			}
			for _, child := range node {
				visit(child)
			}
		case []any:
			for _, child := range node {
				visit(child)
			}
		}
	}
	visit(doc)
	return doc
}

func decodeOpenAPIStruct(t *testing.T, raw []byte) parsedOpenAPIDoc {
	t.Helper()
	var doc parsedOpenAPIDoc
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	return doc
}

func TestGenerateOpenAPI_ZeroRegistryPassThrough(t *testing.T) {
	legacy := []byte("openapi: 3.0.3\r\ninfo:\r\n  title: Baseline\r\n  version: 1.0.0\r\npaths:\r\n  /ping:\r\n    get:\r\n      # keep exact comment\r\n      responses:\r\n        200:\r\n          description: ok\r\n")

	out, err := (*contract.Registry)(nil).GenerateOpenAPI(legacy)
	require.NoError(t, err)
	require.Equal(t, legacy, out, "零注解基线必须原样逐字节保留 legacyYAML（含 CRLF 与注释）")

	// 修改返回切片不应影响原始输入。
	out[0] = 'X'
	require.Equal(t, byte('o'), legacy[0])

	// 仅包含 gateway_exposed=false 服务（0 条 HTTP 路由）同样原样透传基线。
	fb := newTestFile("internal_only.proto", "internal.v1")
	fb.addMessage("PingReq")
	fb.addMessage("PingResp")
	svcOpts := &bladev1.ServiceOptions{
		LogicalService:     "fulfillment",
		DefaultRpcScope:    "blade.rpc.fulfillment.access",
		DefaultRpcIdentity: bladev1.RpcIdentity_MACHINE,
		GatewayExposed:     false,
		BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
	}
	fb.addService("FulfillmentService", svcOpts, methodProto("Ping", ".internal.v1.PingReq", ".internal.v1.PingResp", &bladev1.MethodOptions{
		Rpc: &bladev1.RpcPolicy{Callers: []string{"commerce"}},
	}))
	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	out2, err := reg.GenerateOpenAPI(legacy)
	require.NoError(t, err)
	require.Equal(t, legacy, out2)

	// 非法/空基线必须 Fail-Closed。
	for _, bad := range [][]byte{
		nil,
		[]byte("   \r\n "),
		[]byte(":::invalid_yaml"),
		[]byte("openapi: 3.1.0\npaths:\n  /ping:\n    get:\n      responses:\n        '200': {description: ok}\n"),
		[]byte("openapi: 3.0.3\ninfo:\n  title: NoPaths\n"),
	} {
		_, err := (*contract.Registry)(nil).GenerateOpenAPI(bad)
		require.Error(t, err)
	}
}

func TestGenerateOpenAPI_EmptyLegacyUsesRootTemplate(t *testing.T) {
	fb := newTestFile("demo.proto", "demo.v1")
	fb.addMessage("CreateItemRequest",
		fieldProto("name", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Required: true}),
	)
	fb.addMessage("CreateItemResponse",
		fieldProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
	)
	fb.addService("DemoService", validBaseServiceOpts(),
		methodProto("CreateItem", ".demo.v1.CreateItemRequest", ".demo.v1.CreateItemResponse", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "POST",
				Path:        "/blade-commerce/order/create",
				RequestMode: bladev1.RequestMode_JSON_STRICT,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	out, err := reg.GenerateOpenAPI(nil)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)
	require.Equal(t, "3.0.3", doc.OpenAPI)
	require.NotEmpty(t, doc.Info["title"])
	require.NotEmpty(t, doc.Servers)
	require.NotEmpty(t, doc.Security)
	require.Contains(t, doc.Components.SecuritySchemes, "BladeAuth")
	require.Contains(t, doc.Components.Parameters, "TenantHeader")
	require.Contains(t, doc.Components.Schemas, "ApiResponse")
	require.Contains(t, doc.Paths, "/blade-commerce/order/create")
}

func TestGenerateOpenAPI_PathNormalizationAndAdditionalBindings(t *testing.T) {
	fb := newTestFile("items.proto", "catalog.v1")
	fb.addMessage("GetItemRequest",
		fieldProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true, Required: true}),
		fieldProto("verbose", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", nil),
	)
	fb.addMessage("ItemDTO",
		fieldProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
	)

	mOpts := &bladev1.MethodOptions{
		Http: &bladev1.HttpBinding{
			Method:       "GET",
			Path:         "/blade-commerce/item/:id",
			RequestMode:  bladev1.RequestMode_QUERY,
			ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			AdditionalBindings: []*bladev1.HttpBinding{
				{
					Method: "DELETE",
					Path:   "/blade-commerce/item/:id",
				},
			},
		},
		Auth: &bladev1.AuthPolicy{
			Access:      bladev1.AccessLevel_PERMISSION,
			Permissions: []string{"commerce:item:view"},
		},
	}
	fb.addService("CatalogService", validBaseServiceOpts(),
		methodProto("GetOrDeleteItem", ".catalog.v1.GetItemRequest", ".catalog.v1.ItemDTO", mOpts),
	)

	legacy := []byte(`openapi: "3.0.3"
info:
  title: Legacy
  version: "1.0.0"
paths:
  /ping:
    get:
      operationId: CatalogService_GetOrDeleteItem
      responses:
        "200":
          description: ok
`)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	out, err := reg.GenerateOpenAPI(legacy)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)
	itemPath, ok := doc.Paths["/blade-commerce/item/{id}"]
	require.True(t, ok, ":id 必须规范化为 {id}")
	require.Contains(t, itemPath, "get")
	require.Contains(t, itemPath, "delete")

	getOp := itemPath["get"]
	delOp := itemPath["delete"]
	require.Equal(t, "/catalog.v1.CatalogService/GetOrDeleteItem", getOp["x-rpc"])
	require.Equal(t, "/catalog.v1.CatalogService/GetOrDeleteItem", delOp["x-rpc"])
	require.NotEqual(t, "CatalogService_GetOrDeleteItem", getOp["operationId"], "不得与 legacy operationId 冲突")
	require.NotEqual(t, getOp["operationId"], delOp["operationId"], "additional_bindings 不得产生重复 operationId")

	var tagNames []string
	for _, tg := range doc.Tags {
		if name, ok := tg["name"].(string); ok {
			tagNames = append(tagNames, name)
		}
	}
	require.Contains(t, tagNames, "CatalogService")
}

func TestGenerateOpenAPI_AccessSecurityPermissionsAndTenant(t *testing.T) {
	fb := newTestFile("access.proto", "auth.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")

	svcOpts := &bladev1.ServiceOptions{
		LogicalService:     "auth",
		DefaultRpcScope:    "blade.rpc.auth.access",
		DefaultRpcIdentity: bladev1.RpcIdentity_EITHER,
		GatewayExposed:     true,
		BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
		DefaultHttpProfile: &bladev1.HttpProfile{
			JsonNaming: bladev1.JsonNaming_SNAKE_CASE,
			TenantMode: bladev1.TenantMode_OPTIONAL,
		},
	}

	fb.addService("AccessService", svcOpts,
		methodProto("PubOptional", ".auth.v1.EmptyReq", ".auth.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-auth/pub-opt", RequestMode: bladev1.RequestMode_QUERY},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC, TenantMode: bladev1.TenantMode_OPTIONAL},
		}),
		methodProto("PubTenantReq", ".auth.v1.EmptyReq", ".auth.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-auth/pub-tenant", RequestMode: bladev1.RequestMode_QUERY},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC, TenantMode: bladev1.TenantMode_REQUIRED},
		}),
		methodProto("Authed", ".auth.v1.EmptyReq", ".auth.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-auth/me", RequestMode: bladev1.RequestMode_QUERY},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
		methodProto("Perm", ".auth.v1.EmptyReq", ".auth.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:         "POST",
				Path:           "/blade-auth/admin/op",
				RequestMode:    bladev1.RequestMode_JSON_STRICT,
				IdempotentMode: bladev1.IdempotentMode_HEADER_KEY,
			},
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"auth:a", "auth:b"},
				PermissionMode:  bladev1.PermissionMode_ANY,
				ExactPermission: true,
			},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	out, err := reg.GenerateOpenAPI(nil)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)

	pubOpt := doc.Paths["/blade-auth/pub-opt"]["get"]
	require.Equal(t, "public", pubOpt["x-access"])
	sec, ok := pubOpt["security"].([]any)
	require.True(t, ok, "public 必须显式输出空数组 security: []")
	require.Empty(t, sec)
	require.Nil(t, pubOpt["x-permissions"])
	require.Nil(t, pubOpt["parameters"], "PUBLIC + OPTIONAL 不应附带 TenantHeader")

	pubTen := doc.Paths["/blade-auth/pub-tenant"]["get"]
	require.Equal(t, "public", pubTen["x-access"])
	pubTenParams, ok := pubTen["parameters"].([]any)
	require.True(t, ok)
	require.Len(t, pubTenParams, 1)
	require.Equal(t, "#/components/parameters/TenantHeader", pubTenParams[0].(map[string]any)["$ref"])

	authed := doc.Paths["/blade-auth/me"]["get"]
	require.Equal(t, "authenticated", authed["x-access"])
	require.Nil(t, authed["x-permissions"])
	authedSec, ok := authed["security"].([]any)
	require.True(t, ok)
	require.NotEmpty(t, authedSec)
	require.Contains(t, authed["responses"].(map[string]any), "401")
	require.Contains(t, authed["responses"].(map[string]any), "403")

	perm := doc.Paths["/blade-auth/admin/op"]["post"]
	require.Equal(t, "permission", perm["x-access"])
	require.Equal(t, []any{"auth:a", "auth:b"}, perm["x-permissions"])
	require.Equal(t, "any", perm["x-permission-mode"])
	require.Equal(t, true, perm["x-exact-permission"])
	permParams := perm["parameters"].([]any)
	require.Len(t, permParams, 2)
	require.Equal(t, "Idempotency-Key", permParams[1].(map[string]any)["name"])
	require.Equal(t, "header", permParams[1].(map[string]any)["in"])
}

func TestGenerateOpenAPI_QueryModeExpansion(t *testing.T) {
	fb := newTestFile("query.proto", "query.v1")
	fb.fdp.EnumType = append(fb.fdp.EnumType, &descriptorpb.EnumDescriptorProto{
		Name: proto.String("OrderState"),
		Value: []*descriptorpb.EnumValueDescriptorProto{
			{Name: proto.String("ORDER_STATE_UNSPECIFIED"), Number: proto.Int32(0)},
			{Name: proto.String("ORDER_STATE_PAID"), Number: proto.Int32(1)},
		},
	})

	reqMsg := fb.addMessage("QueryOrdersRequest",
		fieldProto("tenant_id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
		fieldProto("order_id", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true, Required: true}),
		fieldProto("page_size", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT32, "", &bladev1.FieldOptions{Required: true}),
		fieldProto("states", 4, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_ENUM, ".query.v1.OrderState", nil),
		fieldProto("keyword", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "q"}),
		fieldProto("user_note", 6, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
	)
	// 添加 proto3 optional 合成 oneof，确保其视为普通可选查询参数。
	reqMsg.OneofDecl = []*descriptorpb.OneofDescriptorProto{{Name: proto.String("_opt_note")}}
	optField := fieldProto("opt_note", 7, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil)
	optField.Proto3Optional = proto.Bool(true)
	optField.OneofIndex = proto.Int32(0)
	reqMsg.Field = append(reqMsg.Field, optField)

	fb.addMessage("QueryOrdersResponse")

	fb.addService("OrderQueryService", validBaseServiceOpts(),
		methodProto("ListCamel", ".query.v1.QueryOrdersRequest", ".query.v1.QueryOrdersResponse", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "GET",
				Path:         "/blade-commerce/orders/{order_id}",
				RequestMode:  bladev1.RequestMode_QUERY,
				JsonNaming:   bladev1.JsonNaming_CAMEL_CASE,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	out, err := reg.GenerateOpenAPI(nil)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)
	op := doc.Paths["/blade-commerce/orders/{order_id}"]["get"]
	require.Nil(t, op["requestBody"], "GET/QUERY 不得生成 requestBody")

	rawParams := op["parameters"].([]any)
	byName := make(map[string]map[string]any)
	for _, p := range rawParams {
		pm := p.(map[string]any)
		if name, ok := pm["name"].(string); ok {
			byName[name] = pm
		}
	}

	require.NotContains(t, byName, "tenant_id", "server_injected 字段必须从 QUERY 参数中剔除")
	require.NotContains(t, byName, "tenantId")

	pathOrder := byName["order_id"]
	require.Equal(t, "path", pathOrder["in"])
	require.Equal(t, true, pathOrder["required"])
	require.Equal(t, "string", pathOrder["schema"].(map[string]any)["type"])
	require.Contains(t, pathOrder["schema"].(map[string]any)["description"], "十进制")

	pageSize := byName["pageSize"]
	require.Equal(t, "query", pageSize["in"])
	require.Equal(t, true, pageSize["required"])
	require.Equal(t, "integer", pageSize["schema"].(map[string]any)["type"])

	states := byName["states"]
	require.Equal(t, "array", states["schema"].(map[string]any)["type"])
	require.Equal(t, []any{"ORDER_STATE_UNSPECIFIED", "ORDER_STATE_PAID"}, states["schema"].(map[string]any)["items"].(map[string]any)["enum"])

	require.Contains(t, byName, "q", "json_name_override 必须生效")
	require.Contains(t, byName, "userNote", "CAMEL_CASE 命名必须生效")
	require.Contains(t, byName, "optNote", "proto3 optional 必须作为可选 query 参数展开")
}

func TestGenerateOpenAPI_IDListMode(t *testing.T) {
	fb := newTestFile("idlist.proto", "sys.v1")
	fb.addMessage("BatchDeleteRequest",
		fieldProto("ids", 1, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
		fieldProto("reason", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
		fieldProto("operator_id", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{ServerInjected: true}),
	)
	fb.addMessage("BatchDeleteResponse")
	fb.addService("SysService", validBaseServiceOpts(),
		methodProto("RemoveItems", ".sys.v1.BatchDeleteRequest", ".sys.v1.BatchDeleteResponse", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "POST",
				Path:        "/blade-system/items/remove",
				RequestMode: bladev1.RequestMode_ID_LIST,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PERMISSION, Permissions: []string{"sys:item:remove"}},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	out, err := reg.GenerateOpenAPI(nil)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)
	op := doc.Paths["/blade-system/items/remove"]["post"]

	params := op["parameters"].([]any)
	paramNames := make(map[string]map[string]any)
	for _, p := range params {
		pm := p.(map[string]any)
		if name, ok := pm["name"].(string); ok {
			paramNames[name] = pm
		}
	}
	require.Contains(t, paramNames, "ids")
	require.Equal(t, false, paramNames["ids"]["required"])
	require.Contains(t, paramNames, "reason")
	require.NotContains(t, paramNames, "operator_id")

	reqBody := op["requestBody"].(map[string]any)
	require.Equal(t, false, reqBody["required"])
	ref := reqBody["content"].(map[string]any)["application/json"].(map[string]any)["schema"].(map[string]any)["$ref"].(string)
	schemaName := strings.TrimPrefix(ref, "#/components/schemas/")
	schema := doc.Components.Schemas[schemaName]
	props := schema["properties"].(map[string]any)
	require.Contains(t, props, "ids")
	require.Contains(t, props, "ids_str")
	require.Contains(t, props, "reason")
	require.NotContains(t, props, "operator_id")
	idsItems := props["ids"].(map[string]any)["items"].(map[string]any)
	require.Equal(t, "string", idsItems["type"])
	require.Contains(t, idsItems["description"], "十进制")
}

func TestGenerateOpenAPI_JSONStrictVsJSONAndFieldOptions(t *testing.T) {
	fb := newTestFile("json_modes.proto", "pay.v1")
	fb.addMessage("NestedObj",
		fieldProto("label", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
	)
	fb.addMessage("CheckoutRechargeRequest",
		fieldProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true, Required: true}),
		fieldProto("package_id", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true, Required: true}),
		fieldProto("client_ip", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
		fieldProto("secret_token", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{WriteOnly: true}),
		fieldProto("optional_note", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
		fieldProto("nested", 6, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".pay.v1.NestedObj", nil),
	)
	fb.addMessage("CheckoutResp")
	fb.addService("PaymentService", validBaseServiceOpts(),
		methodProto("StrictCheckout", ".pay.v1.CheckoutRechargeRequest", ".pay.v1.CheckoutResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "POST",
				Path:        "/blade-commerce/checkout/{id}",
				RequestMode: bladev1.RequestMode_JSON_STRICT,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
		methodProto("LooseCheckout", ".pay.v1.CheckoutRechargeRequest", ".pay.v1.CheckoutResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "PUT",
				Path:        "/blade-commerce/checkout-loose",
				RequestMode: bladev1.RequestMode_JSON,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	out, err := reg.GenerateOpenAPI(nil)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)

	strictRef := doc.Paths["/blade-commerce/checkout/{id}"]["post"]["requestBody"].(map[string]any)["content"].(map[string]any)["application/json"].(map[string]any)["schema"].(map[string]any)["$ref"].(string)
	strictSchema := doc.Components.Schemas[strings.TrimPrefix(strictRef, "#/components/schemas/")]
	require.Equal(t, false, strictSchema["additionalProperties"])
	require.Equal(t, []any{"package_id"}, strictSchema["required"], "路径参数 id 已满足 required，不应重复放入 requestBody.required")

	strictProps := strictSchema["properties"].(map[string]any)
	require.NotContains(t, strictProps, "client_ip", "server_injected 必须从请求 Schema 剔除")
	require.Equal(t, true, strictProps["secret_token"].(map[string]any)["writeOnly"])
	require.Nil(t, strictProps["optional_note"].(map[string]any)["nullable"], "JSON_STRICT 不应标注 nullable: true")
	pkgProp := strictProps["package_id"].(map[string]any)
	require.Equal(t, "string", pkgProp["type"])
	require.Equal(t, "^(0|[1-9][0-9]{0,18})$", pkgProp["pattern"])
	require.Contains(t, pkgProp["description"], "十进制")

	looseRef := doc.Paths["/blade-commerce/checkout-loose"]["put"]["requestBody"].(map[string]any)["content"].(map[string]any)["application/json"].(map[string]any)["schema"].(map[string]any)["$ref"].(string)
	looseSchema := doc.Components.Schemas[strings.TrimPrefix(looseRef, "#/components/schemas/")]
	require.NotEqual(t, strictRef, looseRef, "JSON_STRICT 与 JSON 变体不得共享污染同一个 Schema")
	require.Equal(t, []any{"id", "package_id"}, looseSchema["required"])
	looseProps := looseSchema["properties"].(map[string]any)
	require.Equal(t, true, looseProps["optional_note"].(map[string]any)["nullable"], "JSON 模式下非必填字段应允许 null")
	require.Equal(t, true, looseProps["nested"].(map[string]any)["nullable"], "JSON 模式下非必填引用字段应使用 allOf+nullable")
	require.NotEmpty(t, looseProps["nested"].(map[string]any)["allOf"])
}

func TestGenerateOpenAPI_ResponseEnvelopeNoStoreMaskVOAdapter(t *testing.T) {
	fb := newTestFile("resp.proto", "resp.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("PaymentMerchant",
		fieldProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
		fieldProto("contact_phone", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Mask: "phone"}),
	)
	fb.addService("RespService", validBaseServiceOpts(),
		methodProto("GetMerchant", ".resp.v1.EmptyReq", ".resp.v1.PaymentMerchant", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "GET",
				Path:         "/blade-commerce/merchant/detail",
				RequestMode:  bladev1.RequestMode_QUERY,
				ResponseMode: bladev1.ResponseMode_VO_ADAPTER,
				NoStore:      proto.Bool(true),
				MaxBodyBytes: proto.Int64(65536),
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
		methodProto("DownloadReceipt", ".resp.v1.EmptyReq", ".resp.v1.PaymentMerchant", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:        "GET",
				Path:          "/blade-commerce/merchant/receipt",
				CustomHandler: true,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	out, err := reg.GenerateOpenAPI(nil)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)
	op := doc.Paths["/blade-commerce/merchant/detail"]["get"]
	require.Equal(t, true, op["x-vo-adapter"])

	resps := op["responses"].(map[string]any)
	require.Contains(t, resps, "200")
	require.Contains(t, resps, "401")
	require.Contains(t, resps, "403")
	require.Contains(t, resps, "413")
	require.Contains(t, resps, "503")

	resp200 := resps["200"].(map[string]any)
	cc := resp200["headers"].(map[string]any)["Cache-Control"].(map[string]any)["schema"].(map[string]any)
	require.Equal(t, []any{"no-store"}, cc["enum"])

	envRef := resp200["content"].(map[string]any)["application/json"].(map[string]any)["schema"].(map[string]any)["$ref"].(string)
	envSchema := doc.Components.Schemas[strings.TrimPrefix(envRef, "#/components/schemas/")]
	require.Equal(t, true, envSchema["x-vo-adapter"])
	envProps := envSchema["properties"].(map[string]any)
	require.Contains(t, envProps, "code")
	require.Contains(t, envProps, "success")
	require.Contains(t, envProps, "msg")
	require.Contains(t, envProps, "data")

	merchantSchema := doc.Components.Schemas["PaymentMerchant"]
	require.NotNil(t, merchantSchema)
	mProps := merchantSchema["properties"].(map[string]any)
	require.Equal(t, "phone", mProps["contact_phone"].(map[string]any)["x-mask"])
	require.Equal(t, "string", mProps["id"].(map[string]any)["type"])
	require.Contains(t, mProps["id"].(map[string]any)["description"], "十进制")

	dlOp := doc.Paths["/blade-commerce/merchant/receipt"]["get"]
	require.Equal(t, true, dlOp["x-custom-handler"])
	dl200Content := dlOp["responses"].(map[string]any)["200"].(map[string]any)["content"].(map[string]any)
	require.Contains(t, dl200Content, "application/octet-stream")
}

func TestGenerateOpenAPI_MapsWellKnownCyclicAndCrossPackageSchemas(t *testing.T) {
	// 包 1：包含递归树节点、map、Timestamp、StringValue、Empty 以及同名 SharedDTO。
	fb1 := newTestFile("pkg_a.proto", "alpha.v1")
	fb1.fdp.Dependency = append(fb1.fdp.Dependency,
		"google/protobuf/timestamp.proto",
		"google/protobuf/wrappers.proto",
		"google/protobuf/empty.proto",
	)
	fb1.addMessage("SharedDTO",
		fieldProto("alpha_code", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
		fieldProto("secret_key", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
	)
	fb1.addMessage("SharedRespDTO",
		fieldProto("alpha_code", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
	)
	treeReq := fb1.addMessage("TreeNode",
		fieldProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
		fieldProto("children", 2, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".alpha.v1.TreeNode", nil),
		fieldProto("created_at", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", nil),
		fieldProto("alias", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.StringValue", nil),
	)
	treeReq.Field = append(treeReq.Field,
		mapFieldProto(treeReq, "ext_map", 5, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".alpha.v1.SharedDTO", nil),
	)
	treeResp := fb1.addMessage("TreeRespNode",
		fieldProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
		fieldProto("children", 2, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".alpha.v1.TreeRespNode", nil),
	)
	treeResp.Field = append(treeResp.Field,
		mapFieldProto(treeResp, "ext_map", 3, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".alpha.v1.SharedRespDTO", nil),
	)
	fb1.addService("AlphaService", validBaseServiceOpts(),
		methodProto("SaveTree", ".alpha.v1.TreeNode", ".alpha.v1.TreeRespNode", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "POST", Path: "/blade-commerce/alpha/tree", RequestMode: bladev1.RequestMode_JSON_STRICT},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
		methodProto("PingEmpty", ".google.protobuf.Empty", ".google.protobuf.Empty", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-commerce/alpha/ping", RequestMode: bladev1.RequestMode_QUERY},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)

	// 包 2：同样定义 SharedDTO，验证跨包不会互相覆盖。
	fb2 := newTestFile("pkg_b.proto", "beta.v1")
	fb2.addMessage("SharedDTO",
		fieldProto("beta_flag", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", nil),
	)
	fb2.addService("BetaService", validBaseServiceOpts(),
		methodProto("EchoBeta", ".beta.v1.SharedDTO", ".beta.v1.SharedDTO", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "POST", Path: "/blade-commerce/beta/echo", RequestMode: bladev1.RequestMode_JSON},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
	)

	fd1 := fb1.build(t,
		timestamppb.File_google_protobuf_timestamp_proto,
		wrapperspb.File_google_protobuf_wrappers_proto,
		emptypb.File_google_protobuf_empty_proto,
	)
	fd2 := fb2.build(t)

	reg, err := contract.Load(fd1, fd2)
	require.NoError(t, err)

	legacy := []byte(`openapi: "3.0.3"
info:
  title: Legacy
  version: "1.0.0"
components:
  schemas:
    SharedDTO:
      type: object
      properties:
        from_legacy:
          type: string
paths:
  /ping:
    get:
      responses:
        "200":
          description: ok
`)

	out, err := reg.GenerateOpenAPI(legacy)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)
	// legacy SharedDTO 必须保持原样未被覆盖。
	require.Contains(t, doc.Components.Schemas["SharedDTO"]["properties"].(map[string]any), "from_legacy")

	// TreeNode 的请求与响应 Schema 必须独立存在且自引用可解析。
	treePostRef := doc.Paths["/blade-commerce/alpha/tree"]["post"]["requestBody"].(map[string]any)["content"].(map[string]any)["application/json"].(map[string]any)["schema"].(map[string]any)["$ref"].(string)
	treePostSchema := doc.Components.Schemas[strings.TrimPrefix(treePostRef, "#/components/schemas/")]
	treeProps := treePostSchema["properties"].(map[string]any)
	require.Equal(t, "date-time", treeProps["created_at"].(map[string]any)["format"])
	require.Equal(t, true, treeProps["alias"].(map[string]any)["nullable"])
	require.Equal(t, treePostRef, treeProps["children"].(map[string]any)["items"].(map[string]any)["$ref"])

	extRef := treeProps["ext_map"].(map[string]any)["additionalProperties"].(map[string]any)["$ref"].(string)
	extSchema := doc.Components.Schemas[strings.TrimPrefix(extRef, "#/components/schemas/")]
	require.NotContains(t, extSchema["properties"].(map[string]any), "secret_key", "嵌套 map 值中的 server_injected 字段必须被剔除")

	// Beta 路由引用的 SharedDTO 必须包含 beta_flag 而非被 Alpha 或 Legacy 覆盖。
	betaRef := doc.Paths["/blade-commerce/beta/echo"]["post"]["requestBody"].(map[string]any)["content"].(map[string]any)["application/json"].(map[string]any)["schema"].(map[string]any)["$ref"].(string)
	betaSchema := doc.Components.Schemas[strings.TrimPrefix(betaRef, "#/components/schemas/")]
	require.Contains(t, betaSchema["properties"].(map[string]any), "beta_flag")
}

func TestGenerateOpenAPI_LegacyConflictDetection(t *testing.T) {
	fb := newTestFile("conflict.proto", "commerce.v1")
	fb.addMessage("ListCategoryReq")
	fb.addMessage("ListCategoryResp")
	fb.addService("CommerceService", validBaseServiceOpts(),
		methodProto("ListCategories", ".commerce.v1.ListCategoryReq", ".commerce.v1.ListCategoryResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-commerce/category/:id", RequestMode: bladev1.RequestMode_QUERY},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)
	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	// 即使 legacy.yaml 为仅包含 paths 的最小片段且使用 {category_id}，也必须检出同位置参数冲突。
	legacyFragment := []byte(`paths:
  /blade-commerce/category/{category_id}:
    get:
      responses:
        "200":
          description: legacy
`)
	_, err = reg.GenerateOpenAPI(legacyFragment)
	require.Error(t, err)
	msg := strings.ToLower(err.Error())
	require.Contains(t, msg, "conflict")
	require.Contains(t, msg, "duplicate")
	require.Contains(t, msg, "legacy")
	require.Contains(t, msg, "/blade-commerce/category/{id}")
}

func TestGenerateOpenAPI_DeterministicOutput(t *testing.T) {
	buildPair := func() (protoreflect.FileDescriptor, protoreflect.FileDescriptor) {
		fa := newTestFile("det_a.proto", "deta.v1")
		fa.addMessage("AReq", fieldProto("b_field", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil))
		fa.addMessage("AResp")
		fa.addService("AService", validBaseServiceOpts(),
			methodProto("DoA", ".deta.v1.AReq", ".deta.v1.AResp", &bladev1.MethodOptions{
				Http: &bladev1.HttpBinding{Method: "POST", Path: "/blade-commerce/det/a", RequestMode: bladev1.RequestMode_JSON_STRICT},
				Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
			}),
		)

		fb := newTestFile("det_b.proto", "detb.v1")
		fb.addMessage("BReq", fieldProto("a_field", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil))
		fb.addMessage("BResp")
		fb.addService("BService", validBaseServiceOpts(),
			methodProto("DoB", ".detb.v1.BReq", ".detb.v1.BResp", &bladev1.MethodOptions{
				Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-commerce/det/b", RequestMode: bladev1.RequestMode_QUERY},
				Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
				Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
			}),
		)
		return fa.build(t), fb.build(t)
	}

	fdA, fdB := buildPair()
	reg1, err := contract.Load(fdA, fdB)
	require.NoError(t, err)
	reg2, err := contract.Load(fdB, fdA)
	require.NoError(t, err)

	out1, err := reg1.GenerateOpenAPI(nil)
	require.NoError(t, err)
	out2, err := reg2.GenerateOpenAPI(nil)
	require.NoError(t, err)
	require.Equal(t, out1, out2)
	require.NotContains(t, string(out1), "\r\n", "生成模式必须输出确定性 LF 换行")
}

func TestGenerateOpenAPI_PerBindingAuthOverridesAndOptionalAuth(t *testing.T) {
	fb := newTestFile("fanin_oa.proto", "auth.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")

	svcOpts := &bladev1.ServiceOptions{
		LogicalService:     "auth",
		DefaultRpcScope:    "blade.rpc.auth.access",
		DefaultRpcIdentity: bladev1.RpcIdentity_EITHER,
		GatewayExposed:     true,
		BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
		DefaultHttpProfile: &bladev1.HttpProfile{
			JsonNaming: bladev1.JsonNaming_CAMEL_CASE,
			TenantMode: bladev1.TenantMode_OPTIONAL,
		},
	}

	fb.addService("FanInOpenAPIService", svcOpts,
		methodProto("SendEmailCode", ".auth.v1.EmptyReq", ".auth.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:        "POST",
				Path:          "/blade-auth/email/code/send",
				CustomHandler: true,
				AdditionalBindings: []*bladev1.HttpBinding{
					{
						Method:             "POST",
						Path:               "/blade-auth/email/binding/send",
						AccessOverride:     bladev1.AccessLevel_AUTHENTICATED,
						TenantModeOverride: bladev1.TenantMode_REQUIRED,
					},
				},
			},
			Auth: &bladev1.AuthPolicy{
				Access:     bladev1.AccessLevel_PUBLIC,
				TenantMode: bladev1.TenantMode_OPTIONAL,
			},
		}),
		methodProto("ListVPNOptions", ".auth.v1.EmptyReq", ".auth.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:              "GET",
				Path:                "/blade-vpn/accounts/bind/tenants",
				CustomHandler:       true,
				PermissionsOverride: []string{"vpn:account:bind"},
				AdditionalBindings: []*bladev1.HttpBinding{
					{
						Method:              "GET",
						Path:                "/blade-vpn/accounts/manage/create/users",
						PermissionsOverride: []string{"vpn:account:create"},
					},
				},
			},
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"vpn:account:bind", "vpn:account:create"},
				PermissionMode:  bladev1.PermissionMode_ANY,
				ExactPermission: true,
				TenantMode:      bladev1.TenantMode_REQUIRED,
			},
		}),
		methodProto("GetFile", ".auth.v1.EmptyReq", ".auth.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:        "GET",
				Path:          "/blade-resource/attach/content",
				CustomHandler: true,
			},
			Auth: &bladev1.AuthPolicy{
				Access:       bladev1.AccessLevel_PUBLIC,
				TenantMode:   bladev1.TenantMode_OPTIONAL,
				OptionalAuth: true,
			},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	out, err := reg.GenerateOpenAPI(nil)
	require.NoError(t, err)
	assertAllOpenAPIRefsResolve(t, out)

	doc := decodeOpenAPIStruct(t, out)

	codeOp := doc.Paths["/blade-auth/email/code/send"]["post"]
	require.Equal(t, "public", codeOp["x-access"])
	require.Empty(t, codeOp["security"])
	require.Nil(t, codeOp["parameters"])

	bindOp := doc.Paths["/blade-auth/email/binding/send"]["post"]
	require.Equal(t, "authenticated", bindOp["x-access"])
	require.NotEmpty(t, bindOp["security"])
	require.Contains(t, bindOp["responses"].(map[string]any), "401")
	require.Contains(t, bindOp["responses"].(map[string]any), "403")
	require.NotEmpty(t, bindOp["parameters"])

	vpnBindOp := doc.Paths["/blade-vpn/accounts/bind/tenants"]["get"]
	require.Equal(t, "permission", vpnBindOp["x-access"])
	require.Equal(t, []any{"vpn:account:bind"}, vpnBindOp["x-permissions"])
	require.Equal(t, true, vpnBindOp["x-exact-permission"])
	require.Nil(t, vpnBindOp["x-permission-mode"])

	vpnCreateOp := doc.Paths["/blade-vpn/accounts/manage/create/users"]["get"]
	require.Equal(t, "permission", vpnCreateOp["x-access"])
	require.Equal(t, []any{"vpn:account:create"}, vpnCreateOp["x-permissions"])
	require.Equal(t, true, vpnCreateOp["x-exact-permission"])

	fileOp := doc.Paths["/blade-resource/attach/content"]["get"]
	require.Equal(t, "public", fileOp["x-access"])
	require.Equal(t, true, fileOp["x-optional-auth"])
	require.Empty(t, fileOp["security"])
}
