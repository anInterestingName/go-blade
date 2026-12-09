package gateway_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/gateway"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type testContractBuilder struct {
	fdp *descriptorpb.FileDescriptorProto
}

func newTestProtoFile(fileName, pkg string) *testContractBuilder {
	return &testContractBuilder{
		fdp: &descriptorpb.FileDescriptorProto{
			Name:       proto.String(fileName),
			Package:    proto.String(pkg),
			Syntax:     proto.String("proto3"),
			Dependency: []string{"api/proto/blade/v1/contract.proto"},
		},
	}
}

func (b *testContractBuilder) addEnum(name string, values ...string) {
	e := &descriptorpb.EnumDescriptorProto{Name: proto.String(name)}
	for idx, v := range values {
		e.Value = append(e.Value, &descriptorpb.EnumValueDescriptorProto{
			Name:   proto.String(v),
			Number: proto.Int32(int32(idx)),
		})
	}
	b.fdp.EnumType = append(b.fdp.EnumType, e)
}

func (b *testContractBuilder) addMessage(name string, fields ...*descriptorpb.FieldDescriptorProto) *descriptorpb.DescriptorProto {
	msg := &descriptorpb.DescriptorProto{
		Name:  proto.String(name),
		Field: fields,
	}
	b.fdp.MessageType = append(b.fdp.MessageType, msg)
	return msg
}

func (b *testContractBuilder) addService(name string, opts *bladev1.ServiceOptions, methods ...*descriptorpb.MethodDescriptorProto) {
	sd := &descriptorpb.ServiceDescriptorProto{
		Name:   proto.String(name),
		Method: methods,
	}
	if opts != nil {
		so := &descriptorpb.ServiceOptions{}
		proto.SetExtension(so, bladev1.E_Service, opts)
		sd.Options = so
	}
	b.fdp.Service = append(b.fdp.Service, sd)
}

func (b *testContractBuilder) build(t *testing.T, extraFiles ...protoreflect.FileDescriptor) protoreflect.FileDescriptor {
	t.Helper()
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, files.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	for _, ef := range extraFiles {
		require.NoError(t, files.RegisterFile(ef))
	}
	fd, err := protodesc.NewFile(b.fdp, files)
	require.NoError(t, err)
	return fd
}

func fProto(name string, num int32, label descriptorpb.FieldDescriptorProto_Label, typ descriptorpb.FieldDescriptorProto_Type, typeName string, opts *bladev1.FieldOptions) *descriptorpb.FieldDescriptorProto {
	f := &descriptorpb.FieldDescriptorProto{
		Name:   proto.String(name),
		Number: proto.Int32(num),
		Label:  label.Enum(),
		Type:   typ.Enum(),
	}
	if typeName != "" {
		f.TypeName = proto.String(typeName)
	}
	if opts != nil {
		fo := &descriptorpb.FieldOptions{}
		proto.SetExtension(fo, bladev1.E_Field, opts)
		f.Options = fo
	}
	return f
}

func mapField(msg *descriptorpb.DescriptorProto, name string, num int32, keyType, valType descriptorpb.FieldDescriptorProto_Type, valTypeName string, opts *bladev1.FieldOptions) *descriptorpb.FieldDescriptorProto {
	entryName := goPascalCase(name) + "Entry"
	entry := &descriptorpb.DescriptorProto{
		Name:    proto.String(entryName),
		Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
		Field: []*descriptorpb.FieldDescriptorProto{
			{Name: proto.String("key"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: keyType.Enum()},
			{Name: proto.String("value"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: valType.Enum(), TypeName: strPtrIfNotEmpty(valTypeName)},
		},
	}
	msg.NestedType = append(msg.NestedType, entry)
	f := &descriptorpb.FieldDescriptorProto{
		Name:     proto.String(name),
		Number:   proto.Int32(num),
		Label:    descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
		Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
		TypeName: proto.String(entryName),
	}
	if opts != nil {
		fo := &descriptorpb.FieldOptions{}
		proto.SetExtension(fo, bladev1.E_Field, opts)
		f.Options = fo
	}
	return f
}

func goPascalCase(s string) string {
	var b strings.Builder
	for _, part := range strings.Split(s, "_") {
		if part == "" {
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]))
		b.WriteString(part[1:])
	}
	return b.String()
}

func strPtrIfNotEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return proto.String(s)
}

func mProto(name, inputType, outputType string, opts *bladev1.MethodOptions) *descriptorpb.MethodDescriptorProto {
	m := &descriptorpb.MethodDescriptorProto{
		Name:       proto.String(name),
		InputType:  proto.String(inputType),
		OutputType: proto.String(outputType),
	}
	if opts != nil {
		mo := &descriptorpb.MethodOptions{}
		proto.SetExtension(mo, bladev1.E_Method, opts)
		m.Options = mo
	}
	return m
}

func baseSvcOpts(naming bladev1.JsonNaming, tenantMode bladev1.TenantMode) *bladev1.ServiceOptions {
	return &bladev1.ServiceOptions{
		LogicalService:     "commerce",
		DefaultRpcScope:    "blade.rpc.commerce.access",
		DefaultRpcIdentity: bladev1.RpcIdentity_USER,
		GatewayExposed:     true,
		BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
		DefaultHttpProfile: &bladev1.HttpProfile{
			JsonNaming:       naming,
			NoStore:          true,
			OmitAuditPayload: true,
			MaxBodyBytes:     4096,
			TenantMode:       tenantMode,
			ErrorProfile:     bladev1.ErrorProfile_COMMERCE,
		},
	}
}

func findRoute(t *testing.T, reg *contract.Registry, method, path string) contract.HTTPRouteSpec {
	t.Helper()
	for _, r := range reg.HTTPRoutes() {
		if r.HTTPMethod == method && r.Path == path {
			return r
		}
	}
	t.Fatalf("route %s %s not found", method, path)
	return contract.HTTPRouteSpec{}
}

func buildStrictFixture(t *testing.T, naming bladev1.JsonNaming) (*contract.Registry, protoreflect.MessageDescriptor, protoreflect.MessageDescriptor) {
	t.Helper()
	b := newTestProtoFile("test/v1/strict.proto", "test.v1")
	b.addEnum("StatusEnum", "STATUS_UNSPECIFIED", "STATUS_ACTIVE", "STATUS_DISABLED")

	nested := b.addMessage("NestedSpec",
		fProto("code", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Required: true}),
		fProto("nested_ip", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
	)
	_ = nested

	req := b.addMessage("StrictRequest",
		fProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true, Required: true}),
		fProto("enabled", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", &bladev1.FieldOptions{Required: true}),
		fProto("sort", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT32, "", &bladev1.FieldOptions{Required: true}),
		fProto("user_name", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "login_account"}),
		fProto("client_ip", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
		fProto("big_uint", 6, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_UINT64, "", &bladev1.FieldOptions{IdString: true}),
		fProto("optional_id", 7, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{IdString: true}),
		fProto("nested", 8, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.NestedSpec", nil),
		fProto("items", 9, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.NestedSpec", nil),
		fProto("status_enum", 10, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_ENUM, ".test.v1.StatusEnum", nil),
		fProto("choice_a", 11, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
		fProto("choice_b", 12, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
	)
	req.OneofDecl = []*descriptorpb.OneofDescriptorProto{
		{Name: proto.String("mode_choice")},
		{Name: proto.String("_opt_flag")},
	}
	req.Field[10].OneofIndex = proto.Int32(0)
	req.Field[11].OneofIndex = proto.Int32(0)
	optFlag := fProto("opt_flag", 13, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", nil)
	optFlag.Proto3Optional = proto.Bool(true)
	optFlag.OneofIndex = proto.Int32(1)
	req.Field = append(req.Field, optFlag)
	req.Field = append(req.Field, mapField(req, "attrs", 14, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil))
	req.Field = append(req.Field, mapField(req, "nested_map", 15, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.NestedSpec", nil))

	resp := b.addMessage("StrictResponse",
		fProto("user_id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", nil),
		fProto("phone", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Mask: "phone"}),
		fProto("enabled", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", nil),
		fProto("tags", 4, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
		fProto("display_name", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "custom_display"}),
		fProto("secret_list", 6, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Mask: "secret"}),
	)
	_ = resp

	b.addService("StrictService", baseSvcOpts(naming, bladev1.TenantMode_REQUIRED),
		mProto("DoStrict", ".test.v1.StrictRequest", ".test.v1.StrictResponse", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:           "POST",
				Path:             "/blade-test/strict/:id",
				RequestMode:      bladev1.RequestMode_JSON_STRICT,
				ResponseMode:     bladev1.ResponseMode_PROTO_JSON,
				IdempotentMode:   bladev1.IdempotentMode_HEADER_KEY,
				AuditObjectField: "id",
			},
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"test:strict:edit"},
				PermissionMode:  bladev1.PermissionMode_ALL,
				ExactPermission: true,
			},
		}),
		mProto("DoRelaxedJSON", ".test.v1.StrictRequest", ".test.v1.StrictResponse", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "POST",
				Path:         "/blade-test/relaxed",
				RequestMode:  bladev1.RequestMode_JSON,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			},
			Auth: &bladev1.AuthPolicy{
				Access: bladev1.AccessLevel_AUTHENTICATED,
			},
		}),
	)

	fd := b.build(t)
	reg, err := contract.Load(fd)
	require.NoError(t, err)
	return reg, fd.Messages().ByName("StrictRequest"), fd.Messages().ByName("StrictResponse")
}

func authReq(method, path, body string, tid string, uid int64, roles string, perms []string) *http.Request {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	ctx := r.Context()
	if uid > 0 {
		ctx = pkgmiddleware.WithClaims(ctx, &jwt.BladeClaims{
			TenantID: tid,
			UserID:   uid,
			RoleName: roles,
			Account:  "tester",
		})
		ctx = tenant.WithTenant(ctx, tid)
	}
	if perms != nil {
		ctx = pkgmiddleware.WithPermissions(ctx, perms)
	}
	return r.WithContext(ctx)
}

func TestJSONStrictDecodeMatrix(t *testing.T) {
	reg, reqDesc, respDesc := buildStrictFixture(t, bladev1.JsonNaming_SNAKE_CASE)
	route := findRoute(t, reg, http.MethodPost, "/blade-test/strict/:id")

	var capturedReq *dynamicpb.Message
	var capturedIdemKey string
	ep := &gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      route,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		BeforeInvoke: func(ctx context.Context, _ *http.Request, req *dynamicpb.Message) error {
			capturedReq = req
			capturedIdemKey = gateway.IdempotencyKeyFromContext(ctx)
			req.ProtoReflect().Set(reqDesc.Fields().ByName("client_ip"), protoreflect.ValueOfString("203.0.113.10"))
			return nil
		},
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			out := dynamicpb.NewMessage(respDesc)
			out.ProtoReflect().Set(respDesc.Fields().ByName("user_id"), protoreflect.ValueOfInt64(9007199254740993))
			out.ProtoReflect().Set(respDesc.Fields().ByName("phone"), protoreflect.ValueOfString("13800138000"))
			out.ProtoReflect().Set(respDesc.Fields().ByName("display_name"), protoreflect.ValueOfString("Alice"))
			list := out.ProtoReflect().Mutable(respDesc.Fields().ByName("secret_list")).List()
			list.Append(protoreflect.ValueOfString("my-secret-key"))
			return out, nil
		},
	}
	handler := ep.Handler()

	// 1. 合法严格请求（含 false/0、json_name_override、64位 id_string、嵌套、map、opt_flag）
	validBody := `{
		"id":"9007199254740993",
		"enabled":false,
		"sort":0,
		"login_account":"alice",
		"big_uint":"18446744073709551615",
		"optional_id":"",
		"nested":{"code":"N1"},
		"items":[{"code":"I1"}],
		"status_enum":"STATUS_ACTIVE",
		"choice_a":"alpha",
		"opt_flag":true,
		"attrs":{"k1":"v1"},
		"nested_map":{"m1":{"code":"M1"}}
	}`
	req := authReq(http.MethodPost, "/blade-test/strict/9007199254740993", validBody, "t1", 10, "ops", []string{"test:strict:edit"})
	req.Header.Set("Idempotency-Key", "idem-key-001")
	w := httptest.NewRecorder()
	handler(w, req)

	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, "idem-key-001", capturedIdemKey)
	require.Equal(t, int64(9007199254740993), capturedReq.ProtoReflect().Get(reqDesc.Fields().ByName("id")).Int())
	require.Equal(t, "alice", capturedReq.ProtoReflect().Get(reqDesc.Fields().ByName("user_name")).String())
	require.Equal(t, uint64(18446744073709551615), capturedReq.ProtoReflect().Get(reqDesc.Fields().ByName("big_uint")).Uint())
	require.Equal(t, "203.0.113.10", capturedReq.ProtoReflect().Get(reqDesc.Fields().ByName("client_ip")).String())

	// 校验响应：EmitDefaultValues 保留 false/空数组，mask 脱敏，json_name_override 生效。
	var env map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
	require.Equal(t, float64(200), env["code"])
	data := env["data"].(map[string]any)
	require.Equal(t, "9007199254740993", data["user_id"])
	require.Equal(t, "138****8000", data["phone"])
	require.Equal(t, false, data["enabled"])
	require.Equal(t, []any{}, data["tags"])
	require.Equal(t, "Alice", data["custom_display"])
	_, hasOrigDisplay := data["display_name"]
	require.False(t, hasOrigDisplay)
	require.Equal(t, []any{"******"}, data["secret_list"])

	// 2. 负向矩阵：未知字段、别名、重复键、map重复键、null、尾随JSON、server_injected、oneof冲突、缺失required bool/int32、非法id_string
	invalidCases := []struct {
		name string
		body string
	}{
		{"unknown_field", `{"id":"1","enabled":true,"sort":1,"extra":1}`},
		{"case_alias", `{"id":"1","enabled":true,"sort":1,"bigUint":"1"}`},
		{"override_original_name_rejected", `{"id":"1","enabled":true,"sort":1,"user_name":"a"}`},
		{"duplicate_top_key", `{"id":"1","enabled":true,"sort":1,"sort":2}`},
		{"duplicate_escaped_key", `{"id":"1","enabled":true,"sort":1,"s\u006frt":2}`},
		{"duplicate_nested_key", `{"id":"1","enabled":true,"sort":1,"nested":{"code":"a","code":"b"}}`},
		{"duplicate_map_key", `{"id":"1","enabled":true,"sort":1,"attrs":{"a":"1","a":"2"}}`},
		{"null_scalar", `{"id":"1","enabled":true,"sort":1,"login_account":null}`},
		{"null_nested", `{"id":"1","enabled":true,"sort":1,"nested":null}`},
		{"null_list_elem", `{"id":"1","enabled":true,"sort":1,"items":[null]}`},
		{"null_map_val", `{"id":"1","enabled":true,"sort":1,"attrs":{"a":null}}`},
		{"trailing_json", `{"id":"1","enabled":true,"sort":1}{"x":1}`},
		{"non_object_array", `[1,2]`},
		{"empty_body", ``},
		{"server_injected_top", `{"id":"1","enabled":true,"sort":1,"client_ip":"1.1.1.1"}`},
		{"server_injected_nested", `{"id":"1","enabled":true,"sort":1,"nested":{"code":"N1","nested_ip":"1.1.1.1"}}`},
		{"server_injected_map_val", `{"id":"1","enabled":true,"sort":1,"nested_map":{"m":{"code":"N1","nested_ip":"1.1.1.1"}}}`},
		{"oneof_conflict", `{"id":"1","enabled":true,"sort":1,"choice_a":"a","choice_b":"b"}`},
		{"missing_required_bool", `{"id":"1","sort":0}`},
		{"missing_required_int32", `{"id":"1","enabled":false}`},
		{"nested_missing_required", `{"id":"1","enabled":true,"sort":1,"nested":{}}`},
		{"id_string_number", `{"id":1,"enabled":true,"sort":1}`},
		{"id_string_negative", `{"id":"-1","enabled":true,"sort":1}`},
		{"id_string_leading_zero", `{"id":"01","enabled":true,"sort":1}`},
		{"id_string_plus_sign", `{"id":"+1","enabled":true,"sort":1}`},
		{"id_string_space", `{"id":" 1","enabled":true,"sort":1}`},
		{"id_string_non_digit", `{"id":"abc","enabled":true,"sort":1}`},
		{"id_string_empty_required", `{"id":"","enabled":true,"sort":1}`},
		{"id_string_int64_overflow", `{"id":"9223372036854775808","enabled":true,"sort":1}`},
		{"id_string_uint64_overflow", `{"id":"1","enabled":true,"sort":1,"big_uint":"18446744073709551616"}`},
		{"bool_as_string", `{"id":"1","enabled":"true","sort":1}`},
		{"int32_as_float", `{"id":"1","enabled":true,"sort":1.5}`},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			r := authReq(http.MethodPost, "/blade-test/strict/1", tc.body, "t1", 10, "ops", []string{"test:strict:edit"})
			rec := httptest.NewRecorder()
			handler(rec, r)
			var out map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
			require.Equal(t, float64(400), out["code"], "case %s body=%s resp=%s", tc.name, tc.body, rec.Body.String())
			require.Equal(t, false, out["success"])
		})
	}
}

func TestCamelCaseAndRelaxedJSONAndPathVars(t *testing.T) {
	reg, reqDesc, respDesc := buildStrictFixture(t, bladev1.JsonNaming_CAMEL_CASE)
	strictRoute := findRoute(t, reg, http.MethodPost, "/blade-test/strict/:id")
	relaxedRoute := findRoute(t, reg, http.MethodPost, "/blade-test/relaxed")

	// CAMEL_CASE 严格模式接受小驼峰 + json_name_override，拒绝蛇形别名。
	epStrict := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      strictRoute,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			out := dynamicpb.NewMessage(respDesc)
			out.ProtoReflect().Set(respDesc.Fields().ByName("user_id"), protoreflect.ValueOfInt64(42))
			out.ProtoReflect().Set(respDesc.Fields().ByName("display_name"), protoreflect.ValueOfString("Bob"))
			return out, nil
		},
	}).Handler()

	// 路径参数绑定（省略 body 中的 id，仅由 :id 满足 required）
	rCamel := authReq(http.MethodPost, "/blade-test/strict/42", `{"enabled":false,"sort":1,"bigUint":"99","login_account":"bob"}`, "t1", 10, "ops", []string{"test:strict:edit"})
	rCamel = pathvar.WithVars(rCamel, map[string]string{"id": "42"})
	wCamel := httptest.NewRecorder()
	epStrict(wCamel, rCamel)
	require.Equal(t, http.StatusOK, wCamel.Code)
	require.Contains(t, wCamel.Body.String(), `"userId":"42"`)
	require.Contains(t, wCamel.Body.String(), `"custom_display":"Bob"`)
	require.NotContains(t, wCamel.Body.String(), `"user_id"`)

	// 蛇形 big_uint 在 CAMEL_CASE 下必须被拒。
	rSnakeReject := authReq(http.MethodPost, "/blade-test/strict/42", `{"id":"42","enabled":false,"sort":1,"big_uint":"99"}`, "t1", 10, "ops", []string{"test:strict:edit"})
	wSnakeReject := httptest.NewRecorder()
	epStrict(wSnakeReject, rSnakeReject)
	require.Contains(t, wSnakeReject.Body.String(), `"code":400`)

	// RequestModeJSON 允许非必填字段为 null（自动省略），但仍拒绝 required 字段为 null 或未知字段。
	epRelaxed := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      relaxedRoute,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return dynamicpb.NewMessage(respDesc), nil
		},
	}).Handler()

	wNullOpt := httptest.NewRecorder()
	epRelaxed(wNullOpt, authReq(http.MethodPost, "/blade-test/relaxed", `{"id":"10","enabled":false,"sort":0,"nested":null,"login_account":null}`, "t1", 10, "ops", nil))
	require.Contains(t, wNullOpt.Body.String(), `"code":200`)

	wNullReq := httptest.NewRecorder()
	epRelaxed(wNullReq, authReq(http.MethodPost, "/blade-test/relaxed", `{"id":"10","enabled":null,"sort":0}`, "t1", 10, "ops", nil))
	require.Contains(t, wNullReq.Body.String(), `"code":400`)
}

func TestQueryAndIDListModes(t *testing.T) {
	b := newTestProtoFile("test/v1/query.proto", "test.v1")
	b.addEnum("Color", "COLOR_UNSPECIFIED", "COLOR_RED")
	b.addMessage("QueryRequest",
		fProto("page", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT32, "", &bladev1.FieldOptions{Required: true}),
		fProto("active", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", nil),
		fProto("tag_ids", 3, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
		fProto("color", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_ENUM, ".test.v1.Color", nil),
		fProto("secret_ctx", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
	)
	b.addMessage("RemoveRequest",
		fProto("ids", 1, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{Required: true, IdString: true}),
		fProto("server_ctx", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
	)
	b.addMessage("AckResponse",
		fProto("affected", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", nil),
	)
	b.addService("QueryService", baseSvcOpts(bladev1.JsonNaming_SNAKE_CASE, bladev1.TenantMode_OPTIONAL),
		mProto("ListItems", ".test.v1.QueryRequest", ".test.v1.AckResponse", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "GET",
				Path:        "/blade-test/items",
				RequestMode: bladev1.RequestMode_QUERY,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
		mProto("RemoveItems", ".test.v1.RemoveRequest", ".test.v1.AckResponse", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "POST",
				Path:        "/blade-test/items/remove",
				RequestMode: bladev1.RequestMode_ID_LIST,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)
	fd := b.build(t)
	reg, err := contract.Load(fd)
	require.NoError(t, err)

	qDesc := fd.Messages().ByName("QueryRequest")
	rDesc := fd.Messages().ByName("RemoveRequest")
	ackDesc := fd.Messages().ByName("AckResponse")

	var lastQ *dynamicpb.Message
	qHandler := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      findRoute(t, reg, http.MethodGet, "/blade-test/items"),
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(qDesc) },
		Call: func(_ context.Context, req *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			lastQ = req
			return dynamicpb.NewMessage(ackDesc), nil
		},
	}).Handler()

	// 合法 QUERY（含逗号分隔与枚举）
	wQ := httptest.NewRecorder()
	qHandler(wQ, httptest.NewRequest(http.MethodGet, "/blade-test/items?page=2&active=true&tag_ids=101,102&color=COLOR_RED", nil))
	require.Contains(t, wQ.Body.String(), `"code":200`)
	require.Equal(t, int32(2), int32(lastQ.ProtoReflect().Get(qDesc.Fields().ByName("page")).Int()))
	require.Equal(t, true, lastQ.ProtoReflect().Get(qDesc.Fields().ByName("active")).Bool())
	require.Equal(t, 2, lastQ.ProtoReflect().Get(qDesc.Fields().ByName("tag_ids")).List().Len())

	// 拒绝未知 Query 键、server_injected、重复单值参数、缺失 required
	for _, badURL := range []string{
		"/blade-test/items?page=1&unknown=1",
		"/blade-test/items?page=1&secret_ctx=x",
		"/blade-test/items?page=1&page=2",
		"/blade-test/items?active=true",
		"/blade-test/items?page=1&tag_ids=01",
	} {
		wBad := httptest.NewRecorder()
		qHandler(wBad, httptest.NewRequest(http.MethodGet, badURL, nil))
		require.Contains(t, wBad.Body.String(), `"code":400`, badURL)
	}

	// ID_LIST 模式
	var lastIDs []int64
	var lastServerCtx string
	idHandler := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      findRoute(t, reg, http.MethodPost, "/blade-test/items/remove"),
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(rDesc) },
		Call: func(_ context.Context, req *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			l := req.ProtoReflect().Get(rDesc.Fields().ByName("ids")).List()
			lastIDs = nil
			for i := 0; i < l.Len(); i++ {
				lastIDs = append(lastIDs, l.Get(i).Int())
			}
			lastServerCtx = req.ProtoReflect().Get(rDesc.Fields().ByName("server_ctx")).String()
			out := dynamicpb.NewMessage(ackDesc)
			out.ProtoReflect().Set(ackDesc.Fields().ByName("affected"), protoreflect.ValueOfInt64(int64(len(lastIDs))))
			return out, nil
		},
	}).Handler()

	for _, tc := range []struct {
		name string
		url  string
		body string
		want []int64
	}{
		{"query_comma", "/blade-test/items/remove?ids=11,22", "", []int64{11, 22}},
		{"query_repeated", "/blade-test/items/remove?ids=33&ids=44", "", []int64{33, 44}},
		{"json_num_array", "/blade-test/items/remove", `{"ids":[55,66]}`, []int64{55, 66}},
		{"json_str_array", "/blade-test/items/remove", `{"ids":["77","88"]}`, []int64{77, 88}},
		{"json_ids_str", "/blade-test/items/remove", `{"ids_str":"99,100"}`, []int64{99, 100}},
	} {
		lastServerCtx = ""
		w := httptest.NewRecorder()
		idHandler(w, httptest.NewRequest(http.MethodPost, tc.url, strings.NewReader(tc.body)))
		require.Contains(t, w.Body.String(), `"code":200`, tc.name)
		require.Equal(t, tc.want, lastIDs, tc.name)
		require.Empty(t, lastServerCtx, tc.name)
	}

	for _, bad := range []struct {
		name string
		url  string
		body string
	}{
		{"zero_id", "/blade-test/items/remove?ids=0", ""},
		{"empty_ids", "/blade-test/items/remove?ids=", ""},
		{"empty_json", "/blade-test/items/remove", `{}`},
		{"empty_array", "/blade-test/items/remove", `{"ids":[]}`},
		{"both_ids_and_ids_str", "/blade-test/items/remove", `{"ids":[1],"ids_str":"2"}`},
		{"extra_field", "/blade-test/items/remove", `{"ids":[1],"extra":1}`},
		{"null_elem", "/blade-test/items/remove", `{"ids":[null]}`},
		{"query_server_injected", "/blade-test/items/remove?ids=1,2&server_ctx=x", ""},
		{"body_server_injected", "/blade-test/items/remove", `{"ids":[1,2],"server_ctx":"x"}`},
	} {
		w := httptest.NewRecorder()
		idHandler(w, httptest.NewRequest(http.MethodPost, bad.url, strings.NewReader(bad.body)))
		require.Contains(t, w.Body.String(), `"code":400`, bad.name)
	}

	// path-var 绑定到 server_injected 字段必须返回 400。
	rPathInjected := pathvar.WithVars(
		httptest.NewRequest(http.MethodPost, "/blade-test/items/remove", strings.NewReader(`{"ids":[1,2]}`)),
		map[string]string{"server_ctx": "x"},
	)
	wPathInjected := httptest.NewRecorder()
	idHandler(wPathInjected, rPathInjected)
	require.Contains(t, wPathInjected.Body.String(), `"code":400`)

	// q.Has("ids") 同时携带含 server_ctx 的 JSON 体时，server_ctx 绝不能被注入到 proto 消息中。
	lastServerCtx = "sentinel"
	wQueryAndBody := httptest.NewRecorder()
	idHandler(wQueryAndBody, httptest.NewRequest(http.MethodPost, "/blade-test/items/remove?ids=1,2", strings.NewReader(`{"server_ctx":"x"}`)))
	require.Contains(t, wQueryAndBody.Body.String(), `"code":200`)
	require.Equal(t, []int64{1, 2}, lastIDs)
	require.Empty(t, lastServerCtx, "q.Has(ids) 时 JSON 体中的 server_ctx 不得注入 proto 消息")
}

func TestGovernanceAuditMaxBytesIdempotencyExactPermissionAndTenant(t *testing.T) {
	b := newTestProtoFile("test/v1/gov.proto", "test.v1")
	b.addMessage("GovReq",
		fProto("order_no", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Required: true}),
		fProto("secret_token", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{WriteOnly: true}),
	)
	b.addMessage("GovResp",
		fProto("ok", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", nil),
	)
	svcOpts := baseSvcOpts(bladev1.JsonNaming_SNAKE_CASE, bladev1.TenantMode_COMMERCE_FIXED)
	svcOpts.DefaultHttpProfile.MaxBodyBytes = 64
	b.addService("GovService", svcOpts,
		mProto("SubmitOrder", ".test.v1.GovReq", ".test.v1.GovResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:           "POST",
				Path:             "/blade-test/gov/submit",
				RequestMode:      bladev1.RequestMode_JSON_STRICT,
				IdempotentMode:   bladev1.IdempotentMode_HEADER_KEY,
				AuditObjectField: "order_no",
			},
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"gov:order:write"},
				ExactPermission: true,
			},
		}),
		mProto("AnyPermAction", ".test.v1.GovReq", ".test.v1.GovResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:         "POST",
				Path:           "/blade-test/gov/any",
				RequestMode:    bladev1.RequestMode_JSON_STRICT,
				IdempotentMode: bladev1.IdempotentMode_BYPASS_REPLAY,
			},
			Auth: &bladev1.AuthPolicy{
				Access:         bladev1.AccessLevel_PERMISSION,
				Permissions:    []string{"p1", "p2"},
				PermissionMode: bladev1.PermissionMode_ANY,
			},
		}),
	)
	fd := b.build(t)
	reg, err := contract.Load(fd)
	require.NoError(t, err)

	reqDesc := fd.Messages().ByName("GovReq")
	respDesc := fd.Messages().ByName("GovResp")
	submitRoute := findRoute(t, reg, http.MethodPost, "/blade-test/gov/submit")

	var registered []string
	adapters := &gateway.RuntimeAdapters{
		RegisterRoute: func(route contract.HTTPRouteSpec) {
			registered = append(registered, route.Path)
		},
		VerifyTenant: func(ctx context.Context, _ contract.AccessLevel, mode contract.TenantMode) (context.Context, error) {
			if mode == contract.TenantModeCommerceFixed && tenant.FromTenant(ctx) != "shop" {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "经营租户不匹配")
			}
			return ctx, nil
		},
	}

	ep := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      submitRoute,
		Adapters:   adapters,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			out := dynamicpb.NewMessage(respDesc)
			out.ProtoReflect().Set(respDesc.Fields().ByName("ok"), protoreflect.ValueOfBool(true))
			return out, nil
		},
	}).Handler()
	require.Equal(t, []string{"/blade-test/gov/submit"}, registered)

	// 1. 审计中间件在外层预置 WithPayloadOmitted（模拟 routes.go GovernanceMiddleware），验证内层不覆盖 *operationMetadata 指针！
	memAudit := auditlog.NewMemoryRecorder()
	auditedHandler := func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(auditlog.WithPayloadOmitted(r.Context()))
		auditlog.AuditMiddleware("test-gw", memAudit)(ep)(w, r)
	}
	rOK := authReq(http.MethodPost, "/blade-test/gov/submit", `{"order_no":"ORD123","secret_token":"raw-secret"}`, "shop", 1, "staff", []string{"gov:order:write"})
	wOK := httptest.NewRecorder()
	auditedHandler(wOK, rOK)
	require.Equal(t, http.StatusOK, wOK.Code)
	entries := memAudit.Entries()
	require.Len(t, entries, 1)
	require.Contains(t, entries[0].RequestBody, `"object_id":"ORD123"`)
	require.NotContains(t, entries[0].RequestBody, "raw-secret")

	// 2. max_body_bytes -> HTTP 413 JSON
	oversized := `{"order_no":"` + strings.Repeat("X", 100) + `"}`
	w413 := httptest.NewRecorder()
	ep(w413, authReq(http.MethodPost, "/blade-test/gov/submit", oversized, "shop", 1, "staff", []string{"gov:order:write"}))
	require.Equal(t, http.StatusRequestEntityTooLarge, w413.Code)
	require.Contains(t, w413.Body.String(), `"code":413`)

	// 3. HEADER_KEY 幂等头校验：拒绝多值 Idempotency-Key 和任何 Blade-Idempotent-Token
	rDupKey := authReq(http.MethodPost, "/blade-test/gov/submit", `{"order_no":"ORD1"}`, "shop", 1, "staff", []string{"gov:order:write"})
	rDupKey.Header.Add("Idempotency-Key", "k1")
	rDupKey.Header.Add("Idempotency-Key", "k2")
	wDupKey := httptest.NewRecorder()
	ep(wDupKey, rDupKey)
	require.Contains(t, wDupKey.Body.String(), `"code":400`)

	rBladeTok := authReq(http.MethodPost, "/blade-test/gov/submit", `{"order_no":"ORD1"}`, "shop", 1, "staff", []string{"gov:order:write"})
	rBladeTok.Header.Set("Blade-Idempotent-Token", "")
	wBladeTok := httptest.NewRecorder()
	ep(wBladeTok, rBladeTok)
	require.Contains(t, wBladeTok.Body.String(), `"code":400`)

	rBlankKey := authReq(http.MethodPost, "/blade-test/gov/submit", `{"order_no":"ORD1"}`, "shop", 1, "staff", []string{"gov:order:write"})
	rBlankKey.Header.Set("Idempotency-Key", "   ")
	wBlankKey := httptest.NewRecorder()
	ep(wBlankKey, rBlankKey)
	require.Contains(t, wBlankKey.Body.String(), `"code":400`)

	// 4. exact_permission=true 禁止超级管理员和 * 通配符豁免！
	wAdmin := httptest.NewRecorder()
	ep(wAdmin, authReq(http.MethodPost, "/blade-test/gov/submit", `{"order_no":"ORD1"}`, "shop", 1, "administrator", []string{"*", "*:*:*"}))
	require.Equal(t, http.StatusForbidden, wAdmin.Code)

	// 5. COMMERCE_FIXED 经营租户不匹配 -> HTTP 403
	wTenant := httptest.NewRecorder()
	ep(wTenant, authReq(http.MethodPost, "/blade-test/gov/submit", `{"order_no":"ORD1"}`, "other-tenant", 1, "staff", []string{"gov:order:write"}))
	require.Equal(t, http.StatusForbidden, wTenant.Code)

	// 6. PERMISSION_MODE_ANY 且 exact_permission=false 时，任一权限或超管均可通过。
	anyHandler := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      findRoute(t, reg, http.MethodPost, "/blade-test/gov/any"),
		Adapters:   adapters,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return dynamicpb.NewMessage(respDesc), nil
		},
	}).Handler()
	wAny := httptest.NewRecorder()
	anyHandler(wAny, authReq(http.MethodPost, "/blade-test/gov/any", `{"order_no":"ORD2"}`, "shop", 1, "staff", []string{"p2"}))
	require.Equal(t, http.StatusOK, wAny.Code)
}

func TestStage3AndStage4GuardsAndVOAdapterAndCustomHandler(t *testing.T) {
	errMem := errorlog.NewMemoryRecorder()
	withErrorLog := errorlog.ErrorLogMiddleware("test-gateway", errMem)

	b := newTestProtoFile("test/v1/stage34.proto", "test.v1")
	b.addMessage("EmptyReq")
	b.addMessage("LeakResp",
		fProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", nil),
	)
	b.addMessage("SafeResp",
		fProto("phone", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Mask: "phone"}),
	)
	b.addService("StageService", baseSvcOpts(bladev1.JsonNaming_SNAKE_CASE, bladev1.TenantMode_OPTIONAL),
		mProto("WriteCall", ".test.v1.EmptyReq", ".test.v1.SafeResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "POST",
				Path:         "/blade-test/s3/write",
				RequestMode:  bladev1.RequestMode_JSON_STRICT,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE, TimeoutMs: proto.Int32(250)},
		}),
		mProto("VOAction", ".test.v1.EmptyReq", ".test.v1.SafeResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "GET",
				Path:         "/blade-test/s4/vo",
				RequestMode:  bladev1.RequestMode_QUERY,
				ResponseMode: bladev1.ResponseMode_VO_ADAPTER,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
		mProto("StreamHook", ".test.v1.EmptyReq", ".test.v1.SafeResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:        "GET",
				Path:          "/blade-test/custom",
				CustomHandler: true,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
	)
	fd := b.build(t)
	reg, err := contract.Load(fd)
	require.NoError(t, err)

	reqDesc := fd.Messages().ByName("EmptyReq")
	respDesc := fd.Messages().ByName("SafeResp")
	writeRoute := findRoute(t, reg, http.MethodPost, "/blade-test/s3/write")

	// 1. typed-nil client -> HTTP 503
	var nilClient *commercev1.CommerceServiceClient
	epNil := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      writeRoute,
		ClientFn:   func() any { return nilClient },
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			t.Fatal("Call must not run when client is nil")
			return nil, nil
		},
	}).Handler()
	w503 := httptest.NewRecorder()
	epNil(w503, httptest.NewRequest(http.MethodPost, "/blade-test/s3/write", strings.NewReader(`{}`)))
	require.Equal(t, http.StatusServiceUnavailable, w503.Code)
	require.Contains(t, w503.Body.String(), `"商城服务暂不可用"`)

	// 2. timeout_ms + !retryable -> rpc.WithoutRetry() + outbound policy 503 BEFORE domain ErrorMapper
	var sawDeadline bool
	var sawNoRetry bool
	var domainMapperCalled bool
	epPolicy := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      writeRoute,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		ErrorMapper: func(_ context.Context, _ contract.ErrorProfile, err error) error {
			domainMapperCalled = true
			return err
		},
		Call: func(ctx context.Context, _ *dynamicpb.Message, opts ...grpc.CallOption) (*dynamicpb.Message, error) {
			dl, ok := ctx.Deadline()
			sawDeadline = ok && time.Until(dl) <= 300*time.Millisecond
			for _, o := range opts {
				if reflect.DeepEqual(o, rpc.WithoutRetry()) {
					sawNoRetry = true
				}
			}
			return nil, status.Error(codes.Unimplemented, "出站内网 RPC 未获授权")
		},
	}).Handler()
	wPolicy := httptest.NewRecorder()
	withErrorLog(epPolicy)(wPolicy, httptest.NewRequest(http.MethodPost, "/blade-test/s3/write", strings.NewReader(`{}`)))
	require.True(t, sawDeadline)
	require.True(t, sawNoRetry)
	require.False(t, domainMapperCalled, "outbound policy error must short-circuit before domain ErrorMapper")
	require.Contains(t, wPolicy.Body.String(), `"code":503`)
	require.NotEmpty(t, errMem.Entries())
	require.Equal(t, "rpc_outbound_policy_denied", errMem.Entries()[len(errMem.Entries())-1].ErrorType)

	// 3. VO_ADAPTER 缺少 ToVO 时 Validate/Handler Fail-Fast
	voRoute := findRoute(t, reg, http.MethodGet, "/blade-test/s4/vo")
	require.Error(t, (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      voRoute,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return dynamicpb.NewMessage(respDesc), nil
		},
	}).Validate())

	// VO_ADAPTER 返回非指针值结构体时，仍须正确脱敏 mask 标签字段。
	type valueVO struct {
		Phone string `json:"phone" mask:"phone"`
	}
	epVO := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      voRoute,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			out := dynamicpb.NewMessage(respDesc)
			out.ProtoReflect().Set(respDesc.Fields().ByName("phone"), protoreflect.ValueOfString("13912345678"))
			return out, nil
		},
		ToVO: func(r *dynamicpb.Message) any {
			return valueVO{Phone: r.ProtoReflect().Get(respDesc.Fields().ByName("phone")).String()}
		},
	}).Handler()
	wVO := httptest.NewRecorder()
	epVO(wVO, httptest.NewRequest(http.MethodGet, "/blade-test/s4/vo", nil))
	require.Contains(t, wVO.Body.String(), `"phone":"139****5678"`)

	// 4. 运行时 write_only 泄露检测 Fail-Closed（绝不将 write_only 值序列化输出）
	// 构造含 write_only 字段的动态响应描述符来模拟服务端误填充场景。
	bLeak := newTestProtoFile("test/v1/leak.proto", "test.v1")
	bLeak.addMessage("SafeOut",
		fProto("token", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{WriteOnly: true}),
	)
	leakFD := bLeak.build(t)
	leakDesc := leakFD.Messages().ByName("SafeOut")
	epLeak := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      writeRoute,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			out := dynamicpb.NewMessage(leakDesc)
			out.ProtoReflect().Set(leakDesc.Fields().ByName("token"), protoreflect.ValueOfString("top-secret-leak"))
			return out, nil
		},
	}).Handler()
	wLeak := httptest.NewRecorder()
	epLeak(wLeak, httptest.NewRequest(http.MethodPost, "/blade-test/s3/write", strings.NewReader(`{}`)))
	require.Contains(t, wLeak.Body.String(), `"code":500`)
	require.NotContains(t, wLeak.Body.String(), "top-secret-leak")

	// 5. WrapCustomHandler nil 必拒，非 nil 套用外层治理
	customRoute := findRoute(t, reg, http.MethodGet, "/blade-test/custom")
	_, err = gateway.WrapCustomHandlerE(customRoute, nil, nil)
	require.Error(t, err)
	require.Panics(t, func() {
		gateway.WrapCustomHandler(customRoute, nil, nil)
	})
	wrapped := gateway.WrapCustomHandler(customRoute, nil, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("custom-ok"))
	})
	wUnauth := httptest.NewRecorder()
	wrapped(wUnauth, httptest.NewRequest(http.MethodGet, "/blade-test/custom", nil))
	require.Equal(t, http.StatusUnauthorized, wUnauth.Code)

	wCustomOK := httptest.NewRecorder()
	wrapped(wCustomOK, authReq(http.MethodGet, "/blade-test/custom", "", "t1", 9, "user", nil))
	require.Equal(t, http.StatusAccepted, wCustomOK.Code)
	require.Equal(t, "no-store", wCustomOK.Header().Get("Cache-Control"))
	require.Equal(t, "custom-ok", wCustomOK.Body.String())

	// 6. RestPath 规范化 {param} -> :param
	require.Equal(t, "/blade-commerce/payment/notify/:channel/:merchant_id",
		gateway.RestPath("/blade-commerce/payment/notify/{channel}/{merchant_id}"))
}

func TestDecodeRegressionEdgeCases(t *testing.T) {
	// 1. RequestMode_JSON: null 后重复同名键仍必须拒绝 (400)
	regStrict, reqStrictDesc, respStrictDesc := buildStrictFixture(t, bladev1.JsonNaming_SNAKE_CASE)
	relaxedRoute := findRoute(t, regStrict, http.MethodPost, "/blade-test/relaxed")
	epRelaxed := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      relaxedRoute,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqStrictDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return dynamicpb.NewMessage(respStrictDesc), nil
		},
	}).Handler()

	for _, tc := range []struct {
		name string
		body string
	}{
		{"dup_scalar_after_null", `{"id":"10","enabled":false,"sort":0,"login_account":null,"login_account":"alice"}`},
		{"dup_nested_after_null", `{"id":"10","enabled":false,"sort":0,"nested":null,"nested":{"code":"N1"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			epRelaxed(w, authReq(http.MethodPost, "/blade-test/relaxed", tc.body, "t1", 10, "ops", nil))
			require.Contains(t, w.Body.String(), `"code":400`, tc.body)
		})
	}

	// 2. QUERY 模式 oneof 互斥检查与 proto3 optional 共存 + 路径参数绑定 repeated required 不可绕过
	b := newTestProtoFile("test/v1/regress.proto", "test.v1")
	qMsg := b.addMessage("QueryOneofReq",
		fProto("page", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT32, "", &bladev1.FieldOptions{Required: true}),
		fProto("choice_a", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
		fProto("choice_b", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
	)
	optA := fProto("opt_a", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", nil)
	optB := fProto("opt_b", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil)
	optA.Proto3Optional = proto.Bool(true)
	optB.Proto3Optional = proto.Bool(true)
	qMsg.OneofDecl = []*descriptorpb.OneofDescriptorProto{
		{Name: proto.String("filter_choice")},
		{Name: proto.String("_opt_a")},
		{Name: proto.String("_opt_b")},
	}
	qMsg.Field[1].OneofIndex = proto.Int32(0)
	qMsg.Field[2].OneofIndex = proto.Int32(0)
	optA.OneofIndex = proto.Int32(1)
	optB.OneofIndex = proto.Int32(2)
	qMsg.Field = append(qMsg.Field, optA, optB)

	b.addMessage("PathListReq",
		fProto("tags", 1, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Required: true}),
	)
	b.addMessage("RegressResp",
		fProto("ok", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", nil),
	)

	b.addService("RegressService", baseSvcOpts(bladev1.JsonNaming_SNAKE_CASE, bladev1.TenantMode_OPTIONAL),
		mProto("QueryOneof", ".test.v1.QueryOneofReq", ".test.v1.RegressResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "GET",
				Path:        "/blade-test/regress/query",
				RequestMode: bladev1.RequestMode_QUERY,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
		mProto("QueryOneofPath", ".test.v1.QueryOneofReq", ".test.v1.RegressResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "GET",
				Path:        "/blade-test/regress/query/:choice_a",
				RequestMode: bladev1.RequestMode_QUERY,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
		mProto("PathListJSON", ".test.v1.PathListReq", ".test.v1.RegressResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "POST",
				Path:        "/blade-test/regress/path-list/:tags",
				RequestMode: bladev1.RequestMode_JSON_STRICT,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
		mProto("PathListQuery", ".test.v1.PathListReq", ".test.v1.RegressResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "GET",
				Path:        "/blade-test/regress/path-list/:tags",
				RequestMode: bladev1.RequestMode_QUERY,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)

	fd := b.build(t)
	reg, err := contract.Load(fd)
	require.NoError(t, err)

	qOneofDesc := fd.Messages().ByName("QueryOneofReq")
	pathListDesc := fd.Messages().ByName("PathListReq")
	respDesc := fd.Messages().ByName("RegressResp")

	qOneofHandler := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      findRoute(t, reg, http.MethodGet, "/blade-test/regress/query"),
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(qOneofDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return dynamicpb.NewMessage(respDesc), nil
		},
	}).Handler()

	// 互斥 oneof 传两个字段必须返回 400
	wOneofConflict := httptest.NewRecorder()
	qOneofHandler(wOneofConflict, httptest.NewRequest(http.MethodGet, "/blade-test/regress/query?page=1&choice_a=alpha&choice_b=beta", nil))
	require.Contains(t, wOneofConflict.Body.String(), `"code":400`)

	// 单个 oneof 字段 + 多个 proto3 optional 字段允许通过
	wOneofOK := httptest.NewRecorder()
	qOneofHandler(wOneofOK, httptest.NewRequest(http.MethodGet, "/blade-test/regress/query?page=1&choice_a=alpha&opt_a=true&opt_b=hello", nil))
	require.Contains(t, wOneofOK.Body.String(), `"code":200`)

	// 路径参数与查询参数分别传入互斥 oneof 字段也必须拒绝
	qOneofPathHandler := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      findRoute(t, reg, http.MethodGet, "/blade-test/regress/query/:choice_a"),
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(qOneofDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return dynamicpb.NewMessage(respDesc), nil
		},
	}).Handler()
	rOneofPathConflict := pathvar.WithVars(
		httptest.NewRequest(http.MethodGet, "/blade-test/regress/query/alpha?page=1&choice_b=beta", nil),
		map[string]string{"choice_a": "alpha"},
	)
	wOneofPathConflict := httptest.NewRecorder()
	qOneofPathHandler(wOneofPathConflict, rOneofPathConflict)
	require.Contains(t, wOneofPathConflict.Body.String(), `"code":400`)

	// 路径参数匹配 required repeated 字段不得绕过必填校验
	pathListJSONHandler := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      findRoute(t, reg, http.MethodPost, "/blade-test/regress/path-list/:tags"),
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(pathListDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return dynamicpb.NewMessage(respDesc), nil
		},
	}).Handler()

	rPathOnly := pathvar.WithVars(
		httptest.NewRequest(http.MethodPost, "/blade-test/regress/path-list/vip", strings.NewReader(`{}`)),
		map[string]string{"tags": "vip"},
	)
	wPathOnly := httptest.NewRecorder()
	pathListJSONHandler(wPathOnly, rPathOnly)
	require.Contains(t, wPathOnly.Body.String(), `"code":400`)

	rPathWithBody := pathvar.WithVars(
		httptest.NewRequest(http.MethodPost, "/blade-test/regress/path-list/vip", strings.NewReader(`{"tags":["vip"]}`)),
		map[string]string{"tags": "vip"},
	)
	wPathWithBody := httptest.NewRecorder()
	pathListJSONHandler(wPathWithBody, rPathWithBody)
	require.Contains(t, wPathWithBody.Body.String(), `"code":200`)

	pathListQueryHandler := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      findRoute(t, reg, http.MethodGet, "/blade-test/regress/path-list/:tags"),
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(pathListDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return dynamicpb.NewMessage(respDesc), nil
		},
	}).Handler()
	rPathQueryOnly := pathvar.WithVars(
		httptest.NewRequest(http.MethodGet, "/blade-test/regress/path-list/vip", nil),
		map[string]string{"tags": "vip"},
	)
	wPathQueryOnly := httptest.NewRecorder()
	pathListQueryHandler(wPathQueryOnly, rPathQueryOnly)
	require.Contains(t, wPathQueryOnly.Body.String(), `"code":400`)
}

func TestJSONNameOverrideChainAndSwap(t *testing.T) {
	for _, naming := range []bladev1.JsonNaming{bladev1.JsonNaming_SNAKE_CASE, bladev1.JsonNaming_CAMEL_CASE} {
		t.Run(naming.String(), func(t *testing.T) {
			b := newTestProtoFile("test/v1/override_chain.proto", "test.v1")
			b.addMessage("NestedChain",
				fProto("foo", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "bar"}),
				fProto("bar", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "baz"}),
			)
			chainReq := b.addMessage("ChainSwapReq",
				fProto("foo", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "bar", Required: true}),
				fProto("bar", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "baz", Required: true}),
				fProto("a", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "b", Required: true}),
				fProto("b", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "a", Required: true}),
				fProto("nested", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.NestedChain", nil),
			)
			chainResp := b.addMessage("ChainSwapResp",
				fProto("foo", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "bar"}),
				fProto("bar", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "baz"}),
				fProto("a", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "b"}),
				fProto("b", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "a"}),
				fProto("nested", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.NestedChain", nil),
				fProto("items", 6, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.NestedChain", nil),
			)
			chainResp.Field = append(chainResp.Field, mapField(chainResp, "item_map", 7, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.NestedChain", nil))
			_ = chainReq

			b.addService("OverrideService", baseSvcOpts(naming, bladev1.TenantMode_OPTIONAL),
				mProto("EchoChainSwap", ".test.v1.ChainSwapReq", ".test.v1.ChainSwapResp", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{
						Method:       "POST",
						Path:         "/blade-test/override/chain-swap",
						RequestMode:  bladev1.RequestMode_JSON_STRICT,
						ResponseMode: bladev1.ResponseMode_PROTO_JSON,
					},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
					Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
				}),
			)

			fd := b.build(t)
			reg, err := contract.Load(fd)
			require.NoError(t, err)

			reqDesc := fd.Messages().ByName("ChainSwapReq")
			respDesc := fd.Messages().ByName("ChainSwapResp")
			nestedDesc := fd.Messages().ByName("NestedChain")
			route := findRoute(t, reg, http.MethodPost, "/blade-test/override/chain-swap")

			var gotFoo, gotBar, gotA, gotB, gotNestedFoo, gotNestedBar string
			handler := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
				Route:      route,
				NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
				Call: func(_ context.Context, req *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
					gotFoo = req.ProtoReflect().Get(reqDesc.Fields().ByName("foo")).String()
					gotBar = req.ProtoReflect().Get(reqDesc.Fields().ByName("bar")).String()
					gotA = req.ProtoReflect().Get(reqDesc.Fields().ByName("a")).String()
					gotB = req.ProtoReflect().Get(reqDesc.Fields().ByName("b")).String()
					nestedIn := req.ProtoReflect().Get(reqDesc.Fields().ByName("nested")).Message()
					gotNestedFoo = nestedIn.Get(nestedDesc.Fields().ByName("foo")).String()
					gotNestedBar = nestedIn.Get(nestedDesc.Fields().ByName("bar")).String()

					out := dynamicpb.NewMessage(respDesc)
					out.ProtoReflect().Set(respDesc.Fields().ByName("foo"), protoreflect.ValueOfString(gotFoo))
					out.ProtoReflect().Set(respDesc.Fields().ByName("bar"), protoreflect.ValueOfString(gotBar))
					out.ProtoReflect().Set(respDesc.Fields().ByName("a"), protoreflect.ValueOfString(gotA))
					out.ProtoReflect().Set(respDesc.Fields().ByName("b"), protoreflect.ValueOfString(gotB))

					outNested := dynamicpb.NewMessage(nestedDesc)
					outNested.ProtoReflect().Set(nestedDesc.Fields().ByName("foo"), protoreflect.ValueOfString(gotNestedFoo))
					outNested.ProtoReflect().Set(nestedDesc.Fields().ByName("bar"), protoreflect.ValueOfString(gotNestedBar))
					out.ProtoReflect().Set(respDesc.Fields().ByName("nested"), protoreflect.ValueOfMessage(outNested))

					itemElem := dynamicpb.NewMessage(nestedDesc)
					itemElem.ProtoReflect().Set(nestedDesc.Fields().ByName("foo"), protoreflect.ValueOfString("list_foo"))
					itemElem.ProtoReflect().Set(nestedDesc.Fields().ByName("bar"), protoreflect.ValueOfString("list_bar"))
					out.ProtoReflect().Mutable(respDesc.Fields().ByName("items")).List().Append(protoreflect.ValueOfMessage(itemElem))

					mapElem := dynamicpb.NewMessage(nestedDesc)
					mapElem.ProtoReflect().Set(nestedDesc.Fields().ByName("foo"), protoreflect.ValueOfString("map_foo"))
					mapElem.ProtoReflect().Set(nestedDesc.Fields().ByName("bar"), protoreflect.ValueOfString("map_bar"))
					mapKey := "k1"
					if naming == bladev1.JsonNaming_CAMEL_CASE {
						mapKey = "k1Camel"
					}
					out.ProtoReflect().Mutable(respDesc.Fields().ByName("item_map")).Map().Set(protoreflect.ValueOfString(mapKey).MapKey(), protoreflect.ValueOfMessage(mapElem))
					return out, nil
				},
			}).Handler()

			body := `{"bar":"val_from_foo","baz":"val_from_bar","b":"val_from_a","a":"val_from_b","nested":{"bar":"n_foo","baz":"n_bar"}}`
			w := httptest.NewRecorder()
			handler(w, httptest.NewRequest(http.MethodPost, "/blade-test/override/chain-swap", strings.NewReader(body)))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			require.Equal(t, "val_from_foo", gotFoo)
			require.Equal(t, "val_from_bar", gotBar)
			require.Equal(t, "val_from_a", gotA)
			require.Equal(t, "val_from_b", gotB)
			require.Equal(t, "n_foo", gotNestedFoo)
			require.Equal(t, "n_bar", gotNestedBar)

			var env map[string]any
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
			require.Equal(t, float64(200), env["code"])
			data := env["data"].(map[string]any)
			require.Equal(t, "val_from_foo", data["bar"])
			require.Equal(t, "val_from_bar", data["baz"])
			require.Equal(t, "val_from_a", data["b"])
			require.Equal(t, "val_from_b", data["a"])
			_, hasFoo := data["foo"]
			require.False(t, hasFoo)

			nestedOut := data["nested"].(map[string]any)
			require.Equal(t, "n_foo", nestedOut["bar"])
			require.Equal(t, "n_bar", nestedOut["baz"])
			_, hasNestedFoo := nestedOut["foo"]
			require.False(t, hasNestedFoo)

			itemsOut := data["items"].([]any)
			require.Len(t, itemsOut, 1)
			item0 := itemsOut[0].(map[string]any)
			require.Equal(t, "list_foo", item0["bar"])
			require.Equal(t, "list_bar", item0["baz"])

			mapKeyOut := "item_map"
			innerMapKey := "k1"
			if naming == bladev1.JsonNaming_CAMEL_CASE {
				mapKeyOut = "itemMap"
				innerMapKey = "k1Camel"
			}
			mapOut := data[mapKeyOut].(map[string]any)[innerMapKey].(map[string]any)
			require.Equal(t, "map_foo", mapOut["bar"])
			require.Equal(t, "map_bar", mapOut["baz"])
		})
	}
}

func TestWellKnownProtobufTypes(t *testing.T) {
	b := newTestProtoFile("test/v1/wellknown.proto", "test.v1")
	b.fdp.Dependency = append(b.fdp.Dependency,
		"google/protobuf/timestamp.proto",
		"google/protobuf/duration.proto",
		"google/protobuf/struct.proto",
		"google/protobuf/wrappers.proto",
		"google/protobuf/field_mask.proto",
		"google/protobuf/empty.proto",
	)
	reqMsg := b.addMessage("WellKnownReq",
		fProto("at", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", &bladev1.FieldOptions{Required: true}),
		fProto("ttl", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Duration", nil),
		fProto("meta", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Struct", &bladev1.FieldOptions{JsonNameOverride: "metadata"}),
		fProto("dyn_val", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Value", nil),
		fProto("dyn_list", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.ListValue", nil),
		fProto("flag", 6, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.BoolValue", nil),
		fProto("note", 7, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.StringValue", nil),
		fProto("raw_bytes", 8, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.BytesValue", nil),
		fProto("i32", 9, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Int32Value", nil),
		fProto("u32", 10, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.UInt32Value", nil),
		fProto("i64", 11, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Int64Value", nil),
		fProto("u64", 12, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.UInt64Value", nil),
		fProto("f32", 13, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.FloatValue", nil),
		fProto("f64", 14, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.DoubleValue", nil),
		fProto("mask", 15, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.FieldMask", nil),
		fProto("empty_obj", 16, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Empty", nil),
		fProto("server_ts", 17, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", &bladev1.FieldOptions{ServerInjected: true}),
		fProto("history", 18, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", nil),
	)
	reqMsg.Field = append(reqMsg.Field, mapField(reqMsg, "ts_map", 19, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", nil))

	b.addMessage("WellKnownResp",
		fProto("at", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", &bladev1.FieldOptions{JsonNameOverride: "created_at"}),
		fProto("ttl", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Duration", nil),
		fProto("meta", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Struct", &bladev1.FieldOptions{JsonNameOverride: "metadata"}),
		fProto("dyn_val", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Value", nil),
		fProto("dyn_list", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.ListValue", nil),
		fProto("flag", 6, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.BoolValue", nil),
		fProto("note", 7, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.StringValue", nil),
		fProto("raw_bytes", 8, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.BytesValue", nil),
		fProto("i32", 9, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Int32Value", nil),
		fProto("u32", 10, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.UInt32Value", nil),
		fProto("i64", 11, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Int64Value", nil),
		fProto("u64", 12, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.UInt64Value", nil),
		fProto("f32", 13, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.FloatValue", nil),
		fProto("f64", 14, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.DoubleValue", nil),
		fProto("mask", 15, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.FieldMask", nil),
		fProto("empty_obj", 16, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Empty", nil),
	)

	b.addService("WellKnownService", baseSvcOpts(bladev1.JsonNaming_SNAKE_CASE, bladev1.TenantMode_OPTIONAL),
		mProto("StrictWellKnown", ".test.v1.WellKnownReq", ".test.v1.WellKnownResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "POST",
				Path:         "/blade-test/wellknown/strict",
				RequestMode:  bladev1.RequestMode_JSON_STRICT,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
		mProto("RelaxedWellKnown", ".test.v1.WellKnownReq", ".test.v1.WellKnownResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "POST",
				Path:         "/blade-test/wellknown/relaxed",
				RequestMode:  bladev1.RequestMode_JSON,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)

	fd := b.build(t,
		timestamppb.File_google_protobuf_timestamp_proto,
		durationpb.File_google_protobuf_duration_proto,
		structpb.File_google_protobuf_struct_proto,
		wrapperspb.File_google_protobuf_wrappers_proto,
		fieldmaskpb.File_google_protobuf_field_mask_proto,
		emptypb.File_google_protobuf_empty_proto,
	)
	reg, err := contract.Load(fd)
	require.NoError(t, err)

	reqDesc := fd.Messages().ByName("WellKnownReq")
	respDesc := fd.Messages().ByName("WellKnownResp")

	var lastReq *dynamicpb.Message
	echoHandler := func(route contract.HTTPRouteSpec) http.HandlerFunc {
		return (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
			Route:      route,
			NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
			Call: func(_ context.Context, req *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
				lastReq = req
				out := dynamicpb.NewMessage(respDesc)
				for i := 0; i < respDesc.Fields().Len(); i++ {
					rFD := respDesc.Fields().Get(i)
					qFD := reqDesc.Fields().ByName(rFD.Name())
					if qFD != nil && req.ProtoReflect().Has(qFD) {
						out.ProtoReflect().Set(rFD, req.ProtoReflect().Get(qFD))
					}
				}
				return out, nil
			},
		}).Handler()
	}

	strictHandler := echoHandler(findRoute(t, reg, http.MethodPost, "/blade-test/wellknown/strict"))
	relaxedHandler := echoHandler(findRoute(t, reg, http.MethodPost, "/blade-test/wellknown/relaxed"))

	// 1. JSON_STRICT 全量 16 种 Well-Known 类型往返（含 Struct 中包含 "fields" 键、json_name_override、repeated/map Timestamp、Value 为 null）
	fullBody := `{
		"at": "2026-12-03T12:00:00Z",
		"ttl": "1.5s",
		"metadata": {"fields": "literal-not-proto-descriptor", "num": 42, "ok": true, "nil": null},
		"dyn_val": null,
		"dyn_list": [1, "two", null, {"k": "v"}],
		"flag": true,
		"note": "hello",
		"raw_bytes": "SGVsbG8=",
		"i32": -42,
		"u32": 42,
		"i64": "9007199254740993",
		"u64": "18446744073709551615",
		"f32": 1.5,
		"f64": 2.25,
		"mask": "user.name,status",
		"empty_obj": {},
		"history": ["2026-12-03T01:00:00Z"],
		"ts_map": {"start": "2026-12-03T02:00:00Z"}
	}`
	w := httptest.NewRecorder()
	strictHandler(w, httptest.NewRequest(http.MethodPost, "/blade-test/wellknown/strict", strings.NewReader(fullBody)))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	var env map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
	require.Equal(t, float64(200), env["code"], w.Body.String())
	data := env["data"].(map[string]any)
	require.Equal(t, "2026-12-03T12:00:00Z", data["created_at"])
	require.Equal(t, "1.500s", data["ttl"])
	metaOut := data["metadata"].(map[string]any)
	require.Equal(t, "literal-not-proto-descriptor", metaOut["fields"])
	require.Equal(t, float64(42), metaOut["num"])
	require.Nil(t, data["dyn_val"])
	require.True(t, lastReq.ProtoReflect().Has(reqDesc.Fields().ByName("dyn_val")))
	require.Equal(t, []any{float64(1), "two", nil, map[string]any{"k": "v"}}, data["dyn_list"])
	require.Equal(t, true, data["flag"])
	require.Equal(t, "hello", data["note"])
	require.Equal(t, "SGVsbG8=", data["raw_bytes"])
	require.Equal(t, float64(-42), data["i32"])
	require.Equal(t, float64(42), data["u32"])
	require.Equal(t, "9007199254740993", data["i64"])
	require.Equal(t, "18446744073709551615", data["u64"])
	require.Equal(t, 1.5, data["f32"])
	require.Equal(t, 2.25, data["f64"])
	require.Equal(t, "user.name,status", data["mask"])
	require.Equal(t, map[string]any{}, data["empty_obj"])
	require.Equal(t, 1, lastReq.ProtoReflect().Get(reqDesc.Fields().ByName("history")).List().Len())
	require.Equal(t, 1, lastReq.ProtoReflect().Get(reqDesc.Fields().ByName("ts_map")).Map().Len())

	// 2. JSON_STRICT 负向校验矩阵
	invalidStrictCases := []struct {
		name string
		body string
	}{
		{"missing_required_timestamp", `{}`},
		{"null_timestamp", `{"at":null}`},
		{"empty_timestamp", `{"at":""}`},
		{"bad_timestamp", `{"at":"not-a-timestamp"}`},
		{"number_timestamp", `{"at":123456}`},
		{"null_duration", `{"at":"2026-12-03T12:00:00Z","ttl":null}`},
		{"bad_duration", `{"at":"2026-12-03T12:00:00Z","ttl":"10min"}`},
		{"null_struct", `{"at":"2026-12-03T12:00:00Z","metadata":null}`},
		{"non_object_struct", `{"at":"2026-12-03T12:00:00Z","metadata":[1]}`},
		{"dup_key_in_struct", `{"at":"2026-12-03T12:00:00Z","metadata":{"a":1,"a":2}}`},
		{"dup_key_in_value", `{"at":"2026-12-03T12:00:00Z","dyn_val":{"a":1,"a":2}}`},
		{"null_list_value", `{"at":"2026-12-03T12:00:00Z","dyn_list":null}`},
		{"non_array_list_value", `{"at":"2026-12-03T12:00:00Z","dyn_list":{}}`},
		{"null_bool_wrapper", `{"at":"2026-12-03T12:00:00Z","flag":null}`},
		{"string_bool_wrapper", `{"at":"2026-12-03T12:00:00Z","flag":"true"}`},
		{"null_string_wrapper", `{"at":"2026-12-03T12:00:00Z","note":null}`},
		{"number_string_wrapper", `{"at":"2026-12-03T12:00:00Z","note":123}`},
		{"bad_base64_bytes_wrapper", `{"at":"2026-12-03T12:00:00Z","raw_bytes":"not!base64!"}`},
		{"string_int32_wrapper_strict", `{"at":"2026-12-03T12:00:00Z","i32":"12"}`},
		{"overflow_int32_wrapper", `{"at":"2026-12-03T12:00:00Z","i32":2147483648}`},
		{"negative_uint32_wrapper", `{"at":"2026-12-03T12:00:00Z","u32":-1}`},
		{"overflow_int64_wrapper", `{"at":"2026-12-03T12:00:00Z","i64":"9223372036854775808"}`},
		{"negative_uint64_wrapper", `{"at":"2026-12-03T12:00:00Z","u64":"-1"}`},
		{"string_float_wrapper_strict", `{"at":"2026-12-03T12:00:00Z","f32":"1.5"}`},
		{"overflow_float_wrapper", `{"at":"2026-12-03T12:00:00Z","f32":1e40}`},
		{"string_double_wrapper_strict", `{"at":"2026-12-03T12:00:00Z","f64":"1.5"}`},
		{"number_field_mask", `{"at":"2026-12-03T12:00:00Z","mask":123}`},
		{"non_empty_empty_obj", `{"at":"2026-12-03T12:00:00Z","empty_obj":{"a":1}}`},
		{"null_empty_obj", `{"at":"2026-12-03T12:00:00Z","empty_obj":null}`},
		{"server_injected_timestamp", `{"at":"2026-12-03T12:00:00Z","server_ts":"2026-12-03T12:00:00Z"}`},
		{"null_in_repeated_timestamp", `{"at":"2026-12-03T12:00:00Z","history":[null]}`},
		{"null_in_map_timestamp", `{"at":"2026-12-03T12:00:00Z","ts_map":{"a":null}}`},
	}
	for _, tc := range invalidStrictCases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			strictHandler(rec, httptest.NewRequest(http.MethodPost, "/blade-test/wellknown/strict", strings.NewReader(tc.body)))
			var out map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
			require.Equal(t, float64(400), out["code"], "case=%s resp=%s", tc.name, rec.Body.String())
		})
	}

	// 3. RequestMode_JSON 非严格模式：可选 wrapper/well-known 允许 null（跳过设置），required 字段仍拒绝 null，数字包装类型允许数字字符串。
	wRelaxedOK := httptest.NewRecorder()
	relaxedBody := `{"at":"2026-12-03T12:00:00Z","ttl":null,"metadata":null,"flag":null,"note":null,"i32":"42","u32":"7","f32":"1.5","f64":"2.5","dyn_val":null}`
	relaxedHandler(wRelaxedOK, httptest.NewRequest(http.MethodPost, "/blade-test/wellknown/relaxed", strings.NewReader(relaxedBody)))
	require.Contains(t, wRelaxedOK.Body.String(), `"code":200`, wRelaxedOK.Body.String())
	require.False(t, lastReq.ProtoReflect().Has(reqDesc.Fields().ByName("ttl")))
	require.False(t, lastReq.ProtoReflect().Has(reqDesc.Fields().ByName("note")))
	require.True(t, lastReq.ProtoReflect().Has(reqDesc.Fields().ByName("dyn_val")))
	require.True(t, lastReq.ProtoReflect().Has(reqDesc.Fields().ByName("i32")))

	wRelaxedReqNull := httptest.NewRecorder()
	relaxedHandler(wRelaxedReqNull, httptest.NewRequest(http.MethodPost, "/blade-test/wellknown/relaxed", strings.NewReader(`{"at":null}`)))
	require.Contains(t, wRelaxedReqNull.Body.String(), `"code":400`, wRelaxedReqNull.Body.String())
}

func TestPerBindingAuthOverridesInGovernance(t *testing.T) {
	b := newTestProtoFile("test/v1/binding_auth.proto", "test.v1")
	b.addMessage("EmptyReq")
	b.addMessage("EmptyResp")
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
	b.addService("FanInGovService", svcOpts,
		mProto("EmailFlow", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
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
		mProto("VPNOptions", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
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
	)

	fd := b.build(t)
	reg, err := contract.Load(fd)
	require.NoError(t, err)

	okEcho := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":200,"success":true}`))
	}

	// 1. 主绑定 PUBLIC + OPTIONAL 匿名可通过
	codeH := gateway.WrapCustomHandler(findRoute(t, reg, http.MethodPost, "/blade-auth/email/code/send"), nil, okEcho)
	wPub := httptest.NewRecorder()
	codeH(wPub, httptest.NewRequest(http.MethodPost, "/blade-auth/email/code/send", nil))
	require.Equal(t, http.StatusOK, wPub.Code)

	// 2. 附加绑定 AUTHENTICATED + REQUIRED 匿名必拒(401)，带有效 Claims + 租户通过(200)
	bindH := gateway.WrapCustomHandler(findRoute(t, reg, http.MethodPost, "/blade-auth/email/binding/send"), nil, okEcho)
	wAnon := httptest.NewRecorder()
	bindH(wAnon, httptest.NewRequest(http.MethodPost, "/blade-auth/email/binding/send", nil))
	require.Equal(t, http.StatusUnauthorized, wAnon.Code)

	wAuthed := httptest.NewRecorder()
	bindH(wAuthed, authReq(http.MethodPost, "/blade-auth/email/binding/send", "", "t1", 10, "user", nil))
	require.Equal(t, http.StatusOK, wAuthed.Code)

	// 3. 逐绑定权限覆写：仅有 vpn:account:bind 的用户不得访问 vpn:account:create 绑定
	vpnCreateH := gateway.WrapCustomHandler(findRoute(t, reg, http.MethodGet, "/blade-vpn/accounts/manage/create/users"), nil, okEcho)
	wWrongPerm := httptest.NewRecorder()
	vpnCreateH(wWrongPerm, authReq(http.MethodGet, "/blade-vpn/accounts/manage/create/users", "", "t1", 10, "administrator", []string{"vpn:account:bind", "*"}))
	require.Equal(t, http.StatusForbidden, wWrongPerm.Code)

	wExactPerm := httptest.NewRecorder()
	vpnCreateH(wExactPerm, authReq(http.MethodGet, "/blade-vpn/accounts/manage/create/users", "", "t1", 10, "ops", []string{"vpn:account:create"}))
	require.Equal(t, http.StatusOK, wExactPerm.Code)
}

func TestQueryAliasesBindingErrorProfileAndHTTPStatusError(t *testing.T) {
	b := newTestProtoFile("test/alias/v1/alias.proto", "test.alias.v1")
	reqMsg := b.addMessage("QueryAliasReq",
		fProto("tenant_id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{
			QueryAliases: []string{"tenantId"},
		}),
	)
	respMsg := b.addMessage("QueryAliasResp",
		fProto("tenant_id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
	)
	b.addService("AliasService", baseSvcOpts(bladev1.JsonNaming_SNAKE_CASE, bladev1.TenantMode_OPTIONAL),
		mProto("Echo", ".test.alias.v1.QueryAliasReq", ".test.alias.v1.QueryAliasResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "GET",
				Path:         "/blade-test/alias",
				RequestMode:  bladev1.RequestMode_QUERY,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
				ErrorProfile: bladev1.ErrorProfile_VPN_PLAN,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
	)

	reg, err := contract.Load(b.build(t))
	require.NoError(t, err)
	route := findRoute(t, reg, http.MethodGet, "/blade-test/alias")

	reqDesc := reg.Services()[0].Descriptor.Methods().ByName("Echo").Input()
	respDesc := reg.Services()[0].Descriptor.Methods().ByName("Echo").Output()
	_ = reqMsg
	_ = respMsg

	var seenProfile contract.ErrorProfile
	h := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      route,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		BeforeInvoke: func(_ context.Context, r *http.Request, _ *dynamicpb.Message) error {
			if r.URL.Query().Get("tenantId") == "deny" {
				return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无权访问"))
			}
			if r.URL.Query().Get("tenantId") == "err" {
				return status.Error(codes.Unavailable, "down")
			}
			return nil
		},
		Call: func(_ context.Context, req *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			out := dynamicpb.NewMessage(respDesc)
			out.Set(respDesc.Fields().ByName("tenant_id"), req.Get(reqDesc.Fields().ByName("tenant_id")))
			return out, nil
		},
		ErrorMapper: func(_ context.Context, profile contract.ErrorProfile, err error) error {
			seenProfile = profile
			return xerr.NewCodeError(xerr.ServiceUnavailable, "mapped:"+profile.String())
		},
	}).Handler()

	// 1. 兼容别名 tenantId 可正确映射到 tenant_id
	wOK := httptest.NewRecorder()
	h(wOK, httptest.NewRequest(http.MethodGet, "/blade-test/alias?tenantId=100001", nil))
	require.Equal(t, http.StatusOK, wOK.Code)
	require.Contains(t, wOK.Body.String(), `"tenant_id":"100001"`)

	// 2. 同时传入主参数与别名参数时拒绝
	wDup := httptest.NewRecorder()
	h(wDup, httptest.NewRequest(http.MethodGet, "/blade-test/alias?tenantId=100001&tenant_id=000000", nil))
	require.Equal(t, http.StatusOK, wDup.Code)
	require.Contains(t, wDup.Body.String(), `"code":400`)

	// 3. NewHTTPStatusError 保留显式 HTTP 403 状态码
	w403 := httptest.NewRecorder()
	h(w403, httptest.NewRequest(http.MethodGet, "/blade-test/alias?tenantId=deny", nil))
	require.Equal(t, http.StatusForbidden, w403.Code)
	require.Contains(t, w403.Body.String(), "无权访问")

	// 4. Binding 级 ErrorProfile 透传到 MapError
	wMap := httptest.NewRecorder()
	h(wMap, httptest.NewRequest(http.MethodGet, "/blade-test/alias?tenantId=err", nil))
	require.Equal(t, contract.ErrorProfileVPNPlan, seenProfile)
	require.Contains(t, wMap.Body.String(), "mapped:VPN_PLAN")
}

func TestDefaultVerifyTenant_PlatformOnly(t *testing.T) {
	b := newTestProtoFile("test/platform/v1/platform.proto", "test.platform.v1")
	b.addMessage("EmptyReq")
	b.addMessage("EmptyResp")
	b.addService("PlatformService", baseSvcOpts(bladev1.JsonNaming_SNAKE_CASE, bladev1.TenantMode_PLATFORM_ONLY),
		mProto("PublicPlatform", ".test.platform.v1.EmptyReq", ".test.platform.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "GET",
				Path:         "/blade-test/platform/public",
				RequestMode:  bladev1.RequestMode_QUERY,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
			Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
		}),
		mProto("AdminPlatform", ".test.platform.v1.EmptyReq", ".test.platform.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "POST",
				Path:         "/blade-test/platform/admin",
				RequestMode:  bladev1.RequestMode_JSON_STRICT,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			},
			Auth: &bladev1.AuthPolicy{
				Access:      bladev1.AccessLevel_PERMISSION,
				Permissions: []string{"tenant:add"},
			},
			Rpc: &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_USER},
		}),
	)

	reg, err := contract.Load(b.build(t))
	require.NoError(t, err)

	makeHandler := func(path string) http.HandlerFunc {
		method := http.MethodGet
		if strings.HasSuffix(path, "/admin") {
			method = http.MethodPost
		}
		route := findRoute(t, reg, method, path)
		reqDesc := route.Method.Descriptor.Input()
		respDesc := route.Method.Descriptor.Output()
		return (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
			Route:      route,
			NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
			Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
				return dynamicpb.NewMessage(respDesc), nil
			},
		}).Handler()
	}

	pubH := makeHandler("/blade-test/platform/public")
	wPubOK := httptest.NewRecorder()
	pubH(wPubOK, httptest.NewRequest(http.MethodGet, "/blade-test/platform/public", nil))
	require.Equal(t, http.StatusOK, wPubOK.Code)

	wPubDeny := httptest.NewRecorder()
	rPubDeny := httptest.NewRequest(http.MethodGet, "/blade-test/platform/public", nil)
	rPubDeny.Header.Set(tenant.HeaderTenantID, "100001")
	pubH(wPubDeny, rPubDeny)
	require.Equal(t, http.StatusForbidden, wPubDeny.Code)

	adminH := makeHandler("/blade-test/platform/admin")
	wAdminDeny := httptest.NewRecorder()
	adminH(wAdminDeny, authReq(http.MethodPost, "/blade-test/platform/admin", `{}`, "100001", 1, "administrator", []string{"tenant:add"}))
	require.Equal(t, http.StatusForbidden, wAdminDeny.Code)

	wAdminHdrDeny := httptest.NewRecorder()
	rAdminHdrDeny := authReq(http.MethodPost, "/blade-test/platform/admin", `{}`, tenant.DefaultTenantID, 1, "administrator", []string{"tenant:add"})
	rAdminHdrDeny.Header.Set(tenant.HeaderTenantID, "100001")
	adminH(wAdminHdrDeny, rAdminHdrDeny)
	require.Equal(t, http.StatusForbidden, wAdminHdrDeny.Code)

	wAdminOK := httptest.NewRecorder()
	adminH(wAdminOK, authReq(http.MethodPost, "/blade-test/platform/admin", `{}`, tenant.DefaultTenantID, 1, "administrator", []string{"tenant:add"}))
	require.Equal(t, http.StatusOK, wAdminOK.Code)
}

func BenchmarkGatewayEncodeDecode(b *testing.B) {
	fb := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("bench/gateway/v1/bench.proto"),
		Package: proto.String("bench.gateway.v1"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("BenchReq"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("id"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()},
					{Name: proto.String("name"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
				},
			},
			{
				Name: proto.String("BenchResp"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("id"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()},
					{Name: proto.String("name"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
					{Name: proto.String("ok"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BOOL.Enum()},
				},
			},
		},
	}
	fd, err := protodesc.NewFile(fb, protoregistry.GlobalFiles)
	if err != nil {
		b.Fatal(err)
	}
	reqDesc := fd.Messages().ByName("BenchReq")
	respDesc := fd.Messages().ByName("BenchResp")
	respMsg := dynamicpb.NewMessage(respDesc)
	respMsg.Set(respDesc.Fields().ByName("id"), protoreflect.ValueOfInt64(42))
	respMsg.Set(respDesc.Fields().ByName("name"), protoreflect.ValueOfString("blade"))
	respMsg.Set(respDesc.Fields().ByName("ok"), protoreflect.ValueOfBool(true))

	route := contract.HTTPRouteSpec{
		FullMethod: "/bench.gateway.v1.BenchService/Submit",
		HTTPMethod: http.MethodPost,
		Path:       "/blade-bench/submit",
		Method: &contract.MethodSpec{
			FullMethod: "/bench.gateway.v1.BenchService/Submit",
			Input:      reqDesc,
			Output:     respDesc,
			Auth: contract.AuthSpec{
				Access:     contract.AccessPublic,
				TenantMode: contract.TenantModeOptional,
			},
		},
		Binding: contract.HTTPBindingSpec{
			RequestMode:  contract.RequestModeJSONStrict,
			ResponseMode: contract.ResponseModeProtoJSON,
			Auth: contract.AuthSpec{
				Access:     contract.AccessPublic,
				TenantMode: contract.TenantModeOptional,
			},
		},
	}
	h := (&gateway.Endpoint[*dynamicpb.Message, *dynamicpb.Message]{
		Route:      route,
		NewRequest: func() *dynamicpb.Message { return dynamicpb.NewMessage(reqDesc) },
		Call: func(_ context.Context, _ *dynamicpb.Message, _ ...grpc.CallOption) (*dynamicpb.Message, error) {
			return respMsg, nil
		},
	}).Handler()

	body := `{"id":"42","name":"blade"}`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/blade-bench/submit", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		h(w, req)
		if w.Code != http.StatusOK {
			b.Fatalf("unexpected status: %d", w.Code)
		}
	}
}
