package contract_test

import (
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/jwt"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

type testFileBuilder struct {
	fdp *descriptorpb.FileDescriptorProto
}

func newTestFile(fileName, pkg string) *testFileBuilder {
	return &testFileBuilder{
		fdp: &descriptorpb.FileDescriptorProto{
			Name:       proto.String(fileName),
			Package:    proto.String(pkg),
			Syntax:     proto.String("proto3"),
			Dependency: []string{"api/proto/blade/v1/contract.proto"},
		},
	}
}

func (b *testFileBuilder) addMessage(name string, fields ...*descriptorpb.FieldDescriptorProto) *descriptorpb.DescriptorProto {
	msg := &descriptorpb.DescriptorProto{
		Name:  proto.String(name),
		Field: fields,
	}
	b.fdp.MessageType = append(b.fdp.MessageType, msg)
	return msg
}

func fieldProto(name string, num int32, label descriptorpb.FieldDescriptorProto_Label, typ descriptorpb.FieldDescriptorProto_Type, typeName string, opts *bladev1.FieldOptions) *descriptorpb.FieldDescriptorProto {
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

func mapEntryName(fieldName string) string {
	var b strings.Builder
	for _, part := range strings.Split(fieldName, "_") {
		if part == "" {
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]))
		b.WriteString(part[1:])
	}
	b.WriteString("Entry")
	return b.String()
}

func mapFieldProto(msg *descriptorpb.DescriptorProto, name string, num int32, keyType, valType descriptorpb.FieldDescriptorProto_Type, valTypeName string, opts *bladev1.FieldOptions) *descriptorpb.FieldDescriptorProto {
	entryName := mapEntryName(name)
	entry := &descriptorpb.DescriptorProto{
		Name:    proto.String(entryName),
		Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
		Field: []*descriptorpb.FieldDescriptorProto{
			{
				Name:   proto.String("key"),
				Number: proto.Int32(1),
				Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:   keyType.Enum(),
			},
			{
				Name:     proto.String("value"),
				Number:   proto.Int32(2),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     valType.Enum(),
				TypeName: nonEmptyPtr(valTypeName),
			},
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

func nonEmptyPtr(s string) *string {
	if s == "" {
		return nil
	}
	return proto.String(s)
}

func (b *testFileBuilder) addService(name string, svcOpts *bladev1.ServiceOptions, methods ...*descriptorpb.MethodDescriptorProto) *descriptorpb.ServiceDescriptorProto {
	svc := &descriptorpb.ServiceDescriptorProto{
		Name:   proto.String(name),
		Method: methods,
	}
	if svcOpts != nil {
		so := &descriptorpb.ServiceOptions{}
		proto.SetExtension(so, bladev1.E_Service, svcOpts)
		svc.Options = so
	}
	b.fdp.Service = append(b.fdp.Service, svc)
	return svc
}

func methodProto(name, inputType, outputType string, mOpts *bladev1.MethodOptions) *descriptorpb.MethodDescriptorProto {
	m := &descriptorpb.MethodDescriptorProto{
		Name:       proto.String(name),
		InputType:  proto.String(inputType),
		OutputType: proto.String(outputType),
	}
	if mOpts != nil {
		mo := &descriptorpb.MethodOptions{}
		proto.SetExtension(mo, bladev1.E_Method, mOpts)
		m.Options = mo
	}
	return m
}

func (b *testFileBuilder) build(t *testing.T, extra ...protoreflect.FileDescriptor) protoreflect.FileDescriptor {
	t.Helper()
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, files.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	for _, fd := range extra {
		require.NoError(t, files.RegisterFile(fd))
	}
	fd, err := protodesc.NewFile(b.fdp, files)
	require.NoError(t, err)
	return fd
}

func validBaseServiceOpts() *bladev1.ServiceOptions {
	return &bladev1.ServiceOptions{
		LogicalService:     "commerce",
		DefaultRpcScope:    "blade.rpc.commerce.access",
		DefaultRpcIdentity: bladev1.RpcIdentity_USER,
		GatewayExposed:     true,
		BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
		DefaultHttpProfile: &bladev1.HttpProfile{
			JsonNaming:       bladev1.JsonNaming_SNAKE_CASE,
			NoStore:          true,
			OmitAuditPayload: true,
			MaxBodyBytes:     131072,
			TenantMode:       bladev1.TenantMode_COMMERCE_FIXED,
			ErrorProfile:     bladev1.ErrorProfile_COMMERCE,
		},
	}
}

func validBaseMethodOpts() *bladev1.MethodOptions {
	return &bladev1.MethodOptions{
		Http: &bladev1.HttpBinding{
			Method:           "POST",
			Path:             "/blade-commerce/order/create",
			RequestMode:      bladev1.RequestMode_JSON_STRICT,
			ResponseMode:     bladev1.ResponseMode_PROTO_JSON,
			IdempotentMode:   bladev1.IdempotentMode_HEADER_KEY,
			AuditObjectField: "order_no",
			AuditTargetField: "target.account",
		},
		Auth: &bladev1.AuthPolicy{
			Access:          bladev1.AccessLevel_PERMISSION,
			Permissions:     []string{"commerce:order:create"},
			PermissionMode:  bladev1.PermissionMode_ALL,
			TargetUserField: "target_user_id",
		},
		Rpc: &bladev1.RpcPolicy{
			Identity: bladev1.RpcIdentity_INHERIT,
		},
	}
}

func buildValidStandardFile(t *testing.T) protoreflect.FileDescriptor {
	t.Helper()
	fb := newTestFile("test/commerce/v1/commerce.proto", "test.commerce.v1")
	fb.addMessage("TargetRef",
		fieldProto("account", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
	)
	fb.addMessage("CreateOrderReq",
		fieldProto("order_no", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Required: true}),
		fieldProto("target_user_id", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
		fieldProto("client_ip", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
		fieldProto("secret_pin", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{WriteOnly: true}),
		fieldProto("target", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.commerce.v1.TargetRef", nil),
	)
	treeMsg := fb.addMessage("TreeNode",
		fieldProto("id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{IdString: true}),
		fieldProto("phone", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Mask: "phone"}),
		fieldProto("children", 3, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.commerce.v1.TreeNode", nil),
	)
	treeMsg.Field = append(treeMsg.Field, mapFieldProto(treeMsg, "by_key", 4, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.commerce.v1.TreeNode", nil))

	fb.addMessage("QueryListReq",
		fieldProto("current", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT32, "", &bladev1.FieldOptions{Required: true}),
		fieldProto("tags", 2, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
		fieldProto("trace_ip", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
	)
	fb.addMessage("EmptyResp")

	fb.addService("CommerceService", validBaseServiceOpts(),
		methodProto("CreateOrder", ".test.commerce.v1.CreateOrderReq", ".test.commerce.v1.TreeNode", validBaseMethodOpts()),
		methodProto("ListOrders", ".test.commerce.v1.QueryListReq", ".test.commerce.v1.TreeNode", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:           "GET",
				Path:             "/blade-commerce/order/:id/items",
				RequestMode:      bladev1.RequestMode_QUERY,
				ResponseMode:     bladev1.ResponseMode_VO_ADAPTER,
				JsonNaming:       bladev1.JsonNaming_CAMEL_CASE,
				NoStore:          proto.Bool(false),
				OmitAuditPayload: proto.Bool(false),
				MaxBodyBytes:     proto.Int64(0),
				AdditionalBindings: []*bladev1.HttpBinding{
					{
						Method: "POST",
						Path:   "/blade-commerce/order/{id}/items/query",
					},
				},
			},
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"commerce:order:view", "commerce:order:list"},
				PermissionMode:  bladev1.PermissionMode_ANY,
				ExactPermission: true,
				BackendAuthMode: bladev1.BackendAuthMode_GATEWAY_DELEGATED,
				TenantMode:      bladev1.TenantMode_REQUIRED,
			},
			Rpc: &bladev1.RpcPolicy{
				Callers:   []string{"vpn", "desk"},
				Scope:     "blade.rpc.commerce.read",
				TimeoutMs: proto.Int32(3000),
			},
		}),
		methodProto("PublicNotify", ".test.commerce.v1.EmptyResp", ".test.commerce.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:         "POST",
				Path:           "/blade-commerce/notify/wechat",
				CustomHandler:  true,
				IdempotentMode: bladev1.IdempotentMode_BYPASS_REPLAY,
				RateLimitGroup: "payment-notify",
			},
			Auth: &bladev1.AuthPolicy{
				Access: bladev1.AccessLevel_PUBLIC,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity:  bladev1.RpcIdentity_MACHINE,
				Retryable: proto.Bool(true),
			},
		}),
	)

	return fb.build(t)
}

func TestLoad_InheritanceOverridesAndImmutability(t *testing.T) {
	mainFD := buildValidStandardFile(t)

	// 添加一个仅含未标注服务的过渡文件与 contract.proto（0 个服务），Load 应平稳跳过。
	unannotatedFB := newTestFile("test/legacy/v1/legacy.proto", "test.legacy.v1")
	unannotatedFB.addMessage("PingReq")
	unannotatedFB.addService("LegacyService", nil,
		methodProto("Ping", ".test.legacy.v1.PingReq", ".test.legacy.v1.PingReq", nil),
	)
	unannotatedFD := unannotatedFB.build(t)

	reg, err := contract.Load(
		bladev1.File_api_proto_blade_v1_contract_proto,
		mainFD,
		unannotatedFD,
	)
	require.NoError(t, err)

	services := reg.Services()
	require.Len(t, services, 1)
	svc := services[0]
	require.Equal(t, "test.commerce.v1.CommerceService", svc.FullName)
	require.Equal(t, "CommerceService", svc.ShortName)
	require.Equal(t, "test.commerce.v1", svc.Package)
	require.Equal(t, "commerce", svc.LogicalService)
	require.True(t, svc.GatewayExposed)
	require.Equal(t, contract.BackendAuthRealtimeResolve, svc.BackendAuthMode)
	require.Equal(t, contract.JsonNamingSnakeCase, svc.DefaultHTTPProfile.JsonNaming)
	require.Equal(t, contract.ErrorProfileCommerce, svc.DefaultHTTPProfile.ErrorProfile)

	// 验证方法 1：继承服务默认配置。
	createM, ok := reg.Method("/test.commerce.v1.CommerceService/CreateOrder")
	require.True(t, ok)
	require.True(t, createM.HasHTTP)
	require.Equal(t, contract.JsonNamingSnakeCase, createM.HTTP.JsonNaming)
	require.True(t, createM.HTTP.NoStore)
	require.True(t, createM.HTTP.OmitAuditPayload)
	require.Equal(t, int64(131072), createM.HTTP.MaxBodyBytes)
	require.Equal(t, contract.TenantModeCommerceFixed, createM.Auth.TenantMode)
	require.Equal(t, contract.BackendAuthRealtimeResolve, createM.Auth.BackendAuthMode)
	require.Equal(t, contract.RpcIdentityUser, createM.RPC.Identity)
	require.Equal(t, "blade.rpc.commerce.access", createM.RPC.Scope)
	require.False(t, createM.RPC.Retryable)
	require.Equal(t, contract.PermissionModeAll, createM.Auth.PermissionMode)

	// 验证方法 2：方法级显式覆写（false/0/CAMEL_CASE/GATEWAY_DELEGATED/REQUIRED/ANY/VO_ADAPTER）。
	listM, ok := reg.Method("/test.commerce.v1.CommerceService/ListOrders")
	require.True(t, ok)
	require.Equal(t, "/blade-commerce/order/{id}/items", listM.HTTP.NormalizedPath)
	require.Equal(t, contract.JsonNamingCamelCase, listM.HTTP.JsonNaming)
	require.False(t, listM.HTTP.NoStore)
	require.False(t, listM.HTTP.OmitAuditPayload)
	require.Equal(t, int64(0), listM.HTTP.MaxBodyBytes)
	require.Equal(t, contract.ResponseModeVOAdapter, listM.HTTP.ResponseMode)
	require.Equal(t, contract.BackendAuthGatewayDelegated, listM.Auth.BackendAuthMode)
	require.Equal(t, contract.TenantModeRequired, listM.Auth.TenantMode)
	require.Equal(t, contract.PermissionModeAny, listM.Auth.PermissionMode)
	require.True(t, listM.Auth.ExactPermission)
	require.True(t, listM.RPC.Retryable)
	require.Equal(t, int32(3000), listM.RPC.TimeoutMs)
	require.Equal(t, []string{"vpn", "desk"}, listM.RPC.Callers)
	require.Len(t, listM.HTTP.AdditionalBindings, 1)

	// 验证方法 3：PUBLIC + custom_handler + 显式 retryable=true on POST。
	notifyM, ok := reg.Method("/test.commerce.v1.CommerceService/PublicNotify")
	require.True(t, ok)
	require.True(t, notifyM.HTTP.CustomHandler)
	require.Equal(t, contract.RequestModeCustom, notifyM.HTTP.RequestMode)
	require.Equal(t, contract.ResponseModeCustom, notifyM.HTTP.ResponseMode)
	require.Equal(t, contract.AccessPublic, notifyM.Auth.Access)
	require.Equal(t, contract.RpcIdentityMachine, notifyM.RPC.Identity)
	require.True(t, notifyM.RPC.Retryable)

	// 验证 HTTPRoutes 与 PublicPaths。
	routes := reg.HTTPRoutes()
	require.Len(t, routes, 4)
	require.Equal(t, []string{"/blade-commerce/notify/wechat"}, reg.PublicPaths())

	// 验证只读视图不可被调用方原地篡改。
	services[0].LogicalService = "hacked"
	listM.Auth.Permissions[0] = "hacked"
	publicPaths := reg.PublicPaths()
	publicPaths[0] = "/hacked"
	svcAgain, ok := reg.Service("test.commerce.v1.CommerceService")
	require.True(t, ok)
	require.Equal(t, "commerce", svcAgain.LogicalService)
	listAgain, _ := reg.Method("/test.commerce.v1.CommerceService/ListOrders")
	require.Equal(t, "commerce:order:view", listAgain.Auth.Permissions[0])
	require.Equal(t, []string{"/blade-commerce/notify/wechat"}, reg.PublicPaths())

	// LoadStrict 遇到未标注服务应报错。
	_, err = contract.LoadStrict(mainFD, unannotatedFD)
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing required blade.v1.service")
}

func TestLoad_UnknownExtensionBytesFallback(t *testing.T) {
	// 模拟将 FileDescriptorProto 序列化并重新反序列化为未提前解析扩展的原始描述符。
	rawFDP := protodesc.ToFileDescriptorProto(buildValidStandardFile(t))
	blob, err := proto.Marshal(rawFDP)
	require.NoError(t, err)

	var decoded descriptorpb.FileDescriptorProto
	require.NoError(t, proto.Unmarshal(blob, &decoded))

	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, files.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	fd, err := protodesc.NewFile(&decoded, files)
	require.NoError(t, err)

	reg, err := contract.Load(fd)
	require.NoError(t, err)
	require.Len(t, reg.Services(), 1)
}

func TestLoad_AllSupportedMaskRules(t *testing.T) {
	rules := []string{
		"phone", "mobile", "id_card", "idcard", "email",
		"bank_card", "bankcard", "name", "real_name", "secret", "password", "token",
	}
	fb := newTestFile("test/mask/v1/mask.proto", "test.mask.v1")
	var fields []*descriptorpb.FieldDescriptorProto
	for i, rule := range rules {
		fields = append(fields, fieldProto("f_"+rule, int32(i+1), descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{Mask: rule}))
	}
	fb.addMessage("MaskResp", fields...)
	fb.addMessage("EmptyReq")
	fb.addService("MaskService", validBaseServiceOpts(),
		methodProto("GetMasked", ".test.mask.v1.EmptyReq", ".test.mask.v1.MaskResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:       "GET",
				Path:         "/blade-test/mask",
				RequestMode:  bladev1.RequestMode_QUERY,
				ResponseMode: bladev1.ResponseMode_PROTO_JSON,
			},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}),
	)
	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	m, ok := reg.Method("/test.mask.v1.MaskService/GetMasked")
	require.True(t, ok)
	require.Len(t, contract.FieldsOf(m.Output), len(rules))
}

func TestLoad_FailClosedInvariants(t *testing.T) {
	t.Run("no files or nil descriptor or duplicate file or zero annotated", func(t *testing.T) {
		_, err := contract.Load()
		require.Error(t, err)

		_, err = contract.Load(nil)
		require.Error(t, err)

		fd := buildValidStandardFile(t)
		_, err = contract.Load(fd, fd)
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate FileDescriptor")

		_, err = contract.Load(bladev1.File_api_proto_blade_v1_contract_proto)
		require.Error(t, err)
		require.Contains(t, err.Error(), "no annotated services")
	})

	t.Run("duplicate service full name across files", func(t *testing.T) {
		fd1 := buildValidStandardFile(t)
		fb2 := newTestFile("test/commerce/v1/commerce_dup.proto", "test.commerce.v1")
		fb2.addMessage("Empty")
		fb2.addService("CommerceService", validBaseServiceOpts(),
			methodProto("Ping", ".test.commerce.v1.Empty", ".test.commerce.v1.Empty", &bladev1.MethodOptions{
				Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-commerce/ping", RequestMode: bladev1.RequestMode_QUERY},
				Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
			}),
		)
		fd2 := fb2.build(t)
		_, err := contract.Load(fd1, fd2)
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate service")
	})

	t.Run("method annotated without service annotation", func(t *testing.T) {
		fb := newTestFile("test/bad/v1/nosvc.proto", "test.bad.v1")
		fb.addMessage("Msg")
		fb.addService("NoSvc", nil,
			methodProto("Do", ".test.bad.v1.Msg", ".test.bad.v1.Msg", validBaseMethodOpts()),
		)
		_, err := contract.Load(fb.build(t))
		require.Error(t, err)
		require.Contains(t, err.Error(), "lacks blade.v1.service")
	})

	cases := []struct {
		name    string
		build   func(t *testing.T) []protoreflect.FileDescriptor
		wantErr string
	}{
		{
			name: "invalid logical_service",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/svc.proto", "test.bad.v1")
				fb.addMessage("Msg")
				opts := validBaseServiceOpts()
				opts.LogicalService = "Bad_Service"
				fb.addService("S", opts, methodProto("M", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
				}))
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "logical_service",
		},
		{
			name: "default_rpc_scope forbidden machine scope",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/scope.proto", "test.bad.v1")
				fb.addMessage("Msg")
				opts := validBaseServiceOpts()
				opts.DefaultRpcScope = jwt.RPCMachineScope
				fb.addService("S", opts, methodProto("M", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
				}))
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "default_rpc_scope",
		},
		{
			name: "default_rpc_identity cannot be INHERIT",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/id_inherit.proto", "test.bad.v1")
				fb.addMessage("Msg")
				opts := validBaseServiceOpts()
				opts.DefaultRpcIdentity = bladev1.RpcIdentity_INHERIT
				fb.addService("S", opts, methodProto("M", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_USER},
				}))
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "default_rpc_identity cannot be INHERIT",
		},
		{
			name: "unresolved rpc.identity",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/unres_id.proto", "test.bad.v1")
				fb.addMessage("Msg")
				opts := validBaseServiceOpts()
				opts.DefaultRpcIdentity = bladev1.RpcIdentity_RPC_IDENTITY_UNSPECIFIED
				fb.addService("S", opts, methodProto("M", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_INHERIT},
				}))
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "effective rpc.identity",
		},
		{
			name: "unresolved backend_auth_mode",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/bam.proto", "test.bad.v1")
				fb.addMessage("Msg")
				opts := validBaseServiceOpts()
				opts.BackendAuthMode = bladev1.BackendAuthMode_BACKEND_AUTH_MODE_UNSPECIFIED
				fb.addService("S", opts, methodProto("M", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
				}))
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "effective backend_auth_mode",
		},
		{
			name: "invalid method rpc.scope and callers",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/callers.proto", "test.bad.v1")
				fb.addMessage("Msg")
				fb.addService("S", validBaseServiceOpts(), methodProto("M", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					Rpc: &bladev1.RpcPolicy{
						Scope:     jwt.RPCMachineScope,
						Callers:   []string{"vpn", "vpn", "BadCaller"},
						TimeoutMs: proto.Int32(-1),
					},
				}))
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "duplicate rpc.callers",
		},
		{
			name: "gateway_exposed false forbids http, empty callers, and gateway caller",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/internal.proto", "test.bad.v1")
				fb.addMessage("Msg")
				opts := validBaseServiceOpts()
				opts.GatewayExposed = false
				fb.addService("S", opts,
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
						Rpc:  &bladev1.RpcPolicy{Callers: []string{"gateway"}},
					}),
					methodProto("M2", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Rpc: &bladev1.RpcPolicy{},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "gateway_exposed=false",
		},
		{
			name: "invalid http method and path syntax",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/http.proto", "test.bad.v1")
				fb.addMessage("Msg")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "PATCH", Path: "no-slash?x=1", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "must be one of GET, POST, PUT, DELETE",
		},
		{
			name: "nested additional_bindings forbidden",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/nested_ab.proto", "test.bad.v1")
				fb.addMessage("Msg")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:      "POST",
							Path:        "/a/b",
							RequestMode: bladev1.RequestMode_JSON,
							AdditionalBindings: []*bladev1.HttpBinding{
								{
									Method: "GET",
									Path:   "/a/b",
									AdditionalBindings: []*bladev1.HttpBinding{
										{Method: "PUT", Path: "/a/c"},
									},
								},
							},
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "nested additional_bindings",
		},
		{
			name: "normalized HTTP route collision across services",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb1 := newTestFile("test/bad/v1/r1.proto", "test.bad.v1")
				fb1.addMessage("Msg")
				fb1.addService("S1", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-commerce/item/:id", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				fb2 := newTestFile("test/bad/v1/r2.proto", "test.bad2.v1")
				fb2.addMessage("Msg")
				fb2.addService("S2", validBaseServiceOpts(),
					methodProto("M2", ".test.bad2.v1.Msg", ".test.bad2.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/blade-commerce/item/{item_id}", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb1.build(t), fb2.build(t)}
			},
			wantErr: "duplicate HTTP route",
		},
		{
			name: "missing auth.access and missing tenant_mode",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/auth_missing.proto", "test.bad.v1")
				fb.addMessage("Msg")
				opts := validBaseServiceOpts()
				opts.DefaultHttpProfile.TenantMode = bladev1.TenantMode_TENANT_MODE_UNSPECIFIED
				fb.addService("S", opts,
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "requires auth.access",
		},
		{
			name: "PUBLIC with permissions and USER identity",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/pub.proto", "test.bad.v1")
				fb.addMessage("Msg")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/b", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{
							Access:          bladev1.AccessLevel_PUBLIC,
							Permissions:     []string{"p:1"},
							ExactPermission: true,
						},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "PUBLIC route cannot require rpc.identity=USER",
		},
		{
			name: "PERMISSION without permissions or blank or duplicate",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/perm.proto", "test.bad.v1")
				fb.addMessage("Msg")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/1", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PERMISSION},
					}),
					methodProto("M2", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/2", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PERMISSION, Permissions: []string{"", "x", "x"}},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "requires non-empty auth.permissions",
		},
		{
			name: "custom_handler mode contradictions and negative max_body_bytes",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/modes.proto", "test.bad.v1")
				fb.addMessage("Msg")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:       "POST",
							Path:         "/a/1",
							MaxBodyBytes: proto.Int64(-10),
							RequestMode:  bladev1.RequestMode_REQUEST_MODE_CUSTOM,
							ResponseMode: bladev1.ResponseMode_RESPONSE_MODE_CUSTOM,
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
					methodProto("M2", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:        "POST",
							Path:          "/a/2",
							CustomHandler: true,
							RequestMode:   bladev1.RequestMode_JSON_STRICT,
							ResponseMode:  bladev1.ResponseMode_PROTO_JSON,
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "custom_handler=true forbids request_mode",
		},
		{
			name: "missing audit_object_field, audit_target_field, and non-scalar target_user_field",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/fields_ref.proto", "test.bad.v1")
				fb.addMessage("Sub",
					fieldProto("ids", 1, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", nil),
				)
				fb.addMessage("Req",
					fieldProto("sub", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.bad.v1.Sub", nil),
				)
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Req", ".test.bad.v1.Req", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:           "POST",
							Path:             "/a/1",
							RequestMode:      bladev1.RequestMode_JSON_STRICT,
							AuditObjectField: "missing_field",
							AuditTargetField: "sub",
						},
						Auth: &bladev1.AuthPolicy{
							Access:          bladev1.AccessLevel_AUTHENTICATED,
							TargetUserField: "sub.ids",
						},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "cannot be repeated",
		},
		{
			name: "QUERY forbids message, map, and bytes fields",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/query.proto", "test.bad.v1")
				fb.addMessage("Nested", fieldProto("x", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil))
				req := fb.addMessage("QueryBadReq",
					fieldProto("nested", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.bad.v1.Nested", nil),
					fieldProto("raw", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BYTES, "", nil),
				)
				req.Field = append(req.Field, mapFieldProto(req, "attrs", 3, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil))
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.QueryBadReq", ".test.bad.v1.Nested", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/q", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "QUERY request_mode forbids non-scalar field",
		},
		{
			name: "recursive response forbids write_only and server_injected",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/resp_wo.proto", "test.bad.v1")
				fb.addMessage("Req")
				fb.addMessage("SecretLeaf",
					fieldProto("password", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{WriteOnly: true}),
					fieldProto("client_ip", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true}),
				)
				resp := fb.addMessage("Node",
					fieldProto("children", 1, descriptorpb.FieldDescriptorProto_LABEL_REPEATED, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.bad.v1.Node", nil),
				)
				resp.Field = append(resp.Field, mapFieldProto(resp, "secrets", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.bad.v1.SecretLeaf", nil))
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Req", ".test.bad.v1.Node", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/node", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "write_only field is forbidden in response message",
		},
		{
			name: "field option contradictions: server_injected+required, bad mask, bad id_string, json_name_override collision",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/field_opts.proto", "test.bad.v1")
				fb.addMessage("Req",
					fieldProto("ip", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{ServerInjected: true, Required: true}),
					fieldProto("bad_mask", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_INT64, "", &bladev1.FieldOptions{Mask: "unknown_rule"}),
					fieldProto("bad_id", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BOOL, "", &bladev1.FieldOptions{IdString: true}),
					fieldProto("user_name", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
					fieldProto("nick", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "user_name"}),
				)
				fb.addMessage("Empty")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Req", ".test.bad.v1.Empty", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "POST", Path: "/a/fo", RequestMode: bladev1.RequestMode_JSON_STRICT},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "SNAKE_CASE json name \"user_name\" collides",
		},
		{
			name: "additional_bindings QUERY forbids non-scalar fields",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/ab_query.proto", "test.bad.v1")
				fb.addMessage("Nested", fieldProto("x", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil))
				fb.addMessage("QueryBadReq",
					fieldProto("nested", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.bad.v1.Nested", nil),
					fieldProto("raw", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BYTES, "", nil),
				)
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.QueryBadReq", ".test.bad.v1.Nested", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:      "POST",
							Path:        "/a/q",
							RequestMode: bladev1.RequestMode_JSON_STRICT,
							AdditionalBindings: []*bladev1.HttpBinding{
								{
									Method:      "GET",
									Path:        "/a/q",
									RequestMode: bladev1.RequestMode_QUERY,
								},
							},
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "QUERY request_mode forbids non-scalar field",
		},
		{
			name: "duplicate path parameter name in single route",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/dup_param.proto", "test.bad.v1")
				fb.addMessage("Msg")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Msg", ".test.bad.v1.Msg", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:      "GET",
							Path:        "/v1/users/:id/items/{id}",
							RequestMode: bladev1.RequestMode_QUERY,
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "contains duplicate parameter \"id\"",
		},
		{
			name: "json_name_override rejects control chars, quotes, slashes, dots, braces, whitespace",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/bad_json_override.proto", "test.bad.v1")
				fb.addMessage("Req",
					fieldProto("f1", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: `a"b`}),
					fieldProto("f2", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "a.b"}),
					fieldProto("f3", 3, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "a/b"}),
					fieldProto("f4", 4, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "{a}"}),
					fieldProto("f5", 5, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "a\x00b"}),
					fieldProto("f6", 6, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "a b"}),
				)
				fb.addMessage("Empty")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Req", ".test.bad.v1.Empty", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "POST", Path: "/a/bad-json", RequestMode: bladev1.RequestMode_JSON_STRICT},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "invalid json_name_override",
		},
		{
			name: "non-HTTP RPC on gateway_exposed=true service without rpc.callers rejected",
			build: func(t *testing.T) []protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/no_callers_internal.proto", "test.bad.v1")
				fb.addMessage("Empty")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("RenderInternal", ".test.bad.v1.Empty", ".test.bad.v1.Empty", &bladev1.MethodOptions{
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
						Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_USER},
					}),
				)
				return []protoreflect.FileDescriptor{fb.build(t)}
			},
			wantErr: "non-HTTP RPC on gateway-exposed service requires explicit rpc.callers",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := contract.Load(tc.build(t)...)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestLoad_QueryDeduplicationAndHardeningEdgeCases(t *testing.T) {
	t.Run("primary and additional QUERY bindings do not emit duplicate field errors", func(t *testing.T) {
		fb := newTestFile("test/bad/v1/query_dedup.proto", "test.bad.v1")
		fb.addMessage("BadReq",
			fieldProto("raw", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_BYTES, "", nil),
		)
		fb.addMessage("Empty")
		fb.addService("S", validBaseServiceOpts(),
			methodProto("M1", ".test.bad.v1.BadReq", ".test.bad.v1.Empty", &bladev1.MethodOptions{
				Http: &bladev1.HttpBinding{
					Method:      "GET",
					Path:        "/v1/q1",
					RequestMode: bladev1.RequestMode_QUERY,
					AdditionalBindings: []*bladev1.HttpBinding{
						{
							Method:      "GET",
							Path:        "/v1/q2",
							RequestMode: bladev1.RequestMode_QUERY,
						},
					},
				},
				Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
			}),
		)
		_, err := contract.Load(fb.build(t))
		require.Error(t, err)
		require.Equal(t, 1, strings.Count(err.Error(), "QUERY request_mode forbids non-scalar field \"raw\""))
	})

	t.Run("invalid json_name_override edge values and duplicate path params variants", func(t *testing.T) {
		badOverrides := []string{`a\b`, " ", "\t", "1leading_digit", "-leading-dash", "a'b"}
		for _, ov := range badOverrides {
			fb := newTestFile("test/bad/v1/ov.proto", "test.bad.v1")
			fb.addMessage("Req",
				fieldProto("f", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: ov}),
			)
			fb.addMessage("Empty")
			fb.addService("S", validBaseServiceOpts(),
				methodProto("M1", ".test.bad.v1.Req", ".test.bad.v1.Empty", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{Method: "POST", Path: "/v1/ov", RequestMode: bladev1.RequestMode_JSON_STRICT},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
				}),
			)
			_, err := contract.Load(fb.build(t))
			require.Error(t, err, "override=%q", ov)
			require.Contains(t, err.Error(), "invalid json_name_override")
		}

		// 验证合法字符集（字母/下划线开头，含连字符与数字）可通过校验。
		goodFB := newTestFile("test/good/v1/ov.proto", "test.good.v1")
		goodFB.addMessage("Req",
			fieldProto("f", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{JsonNameOverride: "x-user_id2"}),
		)
		goodFB.addMessage("Empty")
		goodFB.addService("S", validBaseServiceOpts(),
			methodProto("M1", ".test.good.v1.Req", ".test.good.v1.Empty", &bladev1.MethodOptions{
				Http: &bladev1.HttpBinding{Method: "POST", Path: "/v1/ov-ok", RequestMode: bladev1.RequestMode_JSON_STRICT},
				Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
			}),
		)
		_, err := contract.Load(goodFB.build(t))
		require.NoError(t, err)

		for _, dupPath := range []string{"/v1/users/:id/items/:id", "/v1/users/{id}/items/{id}", "/v1/users/{id}/items/:id"} {
			fb := newTestFile("test/bad/v1/duppath.proto", "test.bad.v1")
			fb.addMessage("Empty")
			fb.addService("S", validBaseServiceOpts(),
				methodProto("M1", ".test.bad.v1.Empty", ".test.bad.v1.Empty", &bladev1.MethodOptions{
					Http: &bladev1.HttpBinding{Method: "GET", Path: dupPath, RequestMode: bladev1.RequestMode_QUERY},
					Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
				}),
			)
			_, err := contract.Load(fb.build(t))
			require.Error(t, err, "path=%q", dupPath)
			require.Contains(t, err.Error(), "contains duplicate parameter")
		}
	})
}

func TestLoad_PerBindingAuthOverridesAndOptionalAuth(t *testing.T) {
	fb := newTestFile("test/authvpn/v1/fanin.proto", "test.authvpn.v1")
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

	fb.addService("FanInService", svcOpts,
		// 1. SendEmailCode 风格扇入：主绑定 + 第1个附加绑定 PUBLIC/OPTIONAL，第2个附加绑定 AUTHENTICATED/REQUIRED
		methodProto("SendEmailCode", ".test.authvpn.v1.EmptyReq", ".test.authvpn.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:        "POST",
				Path:          "/blade-auth/email/code/send",
				CustomHandler: true,
				AdditionalBindings: []*bladev1.HttpBinding{
					{
						Method: "POST",
						Path:   "/blade-auth/email/enrollment/send",
					},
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
		// 2. ListVPNOptions 风格扇入：逐绑定权限码覆写 + exact_permission 继承/覆写
		methodProto("ListVPNOptions", ".test.authvpn.v1.EmptyReq", ".test.authvpn.v1.EmptyResp", &bladev1.MethodOptions{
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
					{
						Method:                  "GET",
						Path:                    "/blade-vpn/panel/tenant-options",
						PermissionsOverride:     []string{"vpn:panel:plan-view", "vpn:panel:extra"},
						PermissionModeOverride:  bladev1.PermissionMode_ALL,
						ExactPermissionOverride: proto.Bool(false),
					},
				},
			},
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"vpn:account:bind", "vpn:account:create", "vpn:panel:plan-view"},
				PermissionMode:  bladev1.PermissionMode_ANY,
				ExactPermission: true,
				TenantMode:      bladev1.TenantMode_REQUIRED,
			},
			Rpc: &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_USER},
		}),
		// 3. GetFile 风格 optional_auth（分别验证 AuthPolicy.optional_auth 与 HttpBinding.optional_auth）
		methodProto("GetFile", ".test.authvpn.v1.EmptyReq", ".test.authvpn.v1.EmptyResp", &bladev1.MethodOptions{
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
		methodProto("GetPublicOrSigned", ".test.authvpn.v1.EmptyReq", ".test.authvpn.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:        "GET",
				Path:          "/blade-resource/attach/signed",
				CustomHandler: true,
				OptionalAuth:  proto.Bool(true),
				AdditionalBindings: []*bladev1.HttpBinding{
					{
						Method:       "GET",
						Path:         "/blade-resource/attach/plain",
						OptionalAuth: proto.Bool(false),
					},
				},
			},
			Auth: &bladev1.AuthPolicy{
				Access:     bladev1.AccessLevel_PUBLIC,
				TenantMode: bladev1.TenantMode_OPTIONAL,
			},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	// PublicPaths 不得包含被 AccessOverride 覆写为 AUTHENTICATED 的 /blade-auth/email/binding/send
	require.Equal(t, []string{
		"/blade-auth/email/code/send",
		"/blade-auth/email/enrollment/send",
		"/blade-resource/attach/content",
		"/blade-resource/attach/plain",
		"/blade-resource/attach/signed",
	}, reg.PublicPaths())

	// OptionalAuthPaths 仅包含启用了 optional_auth 的 PUBLIC 路径
	optPaths := reg.OptionalAuthPaths()
	require.Equal(t, []string{
		"/blade-resource/attach/content",
		"/blade-resource/attach/signed",
	}, optPaths)
	// 验证不可变性
	optPaths[0] = "/hacked"
	require.Equal(t, []string{
		"/blade-resource/attach/content",
		"/blade-resource/attach/signed",
	}, reg.OptionalAuthPaths())

	routeMap := make(map[string]contract.HTTPRouteSpec)
	for _, r := range reg.HTTPRoutes() {
		routeMap[r.HTTPMethod+" "+r.Path] = r
	}

	rCode := routeMap["POST /blade-auth/email/code/send"]
	require.Equal(t, contract.AccessPublic, rCode.EffectiveAuth().Access)
	require.Equal(t, contract.TenantModeOptional, rCode.EffectiveAuth().TenantMode)

	rBind := routeMap["POST /blade-auth/email/binding/send"]
	require.Equal(t, contract.AccessAuthenticated, rBind.EffectiveAuth().Access)
	require.Equal(t, contract.TenantModeRequired, rBind.EffectiveAuth().TenantMode)

	rVpnBind := routeMap["GET /blade-vpn/accounts/bind/tenants"]
	require.Equal(t, []string{"vpn:account:bind"}, rVpnBind.EffectiveAuth().Permissions)
	require.True(t, rVpnBind.EffectiveAuth().ExactPermission)

	rVpnCreate := routeMap["GET /blade-vpn/accounts/manage/create/users"]
	require.Equal(t, []string{"vpn:account:create"}, rVpnCreate.EffectiveAuth().Permissions)
	require.True(t, rVpnCreate.EffectiveAuth().ExactPermission)

	rVpnPanel := routeMap["GET /blade-vpn/panel/tenant-options"]
	require.Equal(t, []string{"vpn:panel:plan-view", "vpn:panel:extra"}, rVpnPanel.EffectiveAuth().Permissions)
	require.Equal(t, contract.PermissionModeAll, rVpnPanel.EffectiveAuth().PermissionMode)
	require.False(t, rVpnPanel.EffectiveAuth().ExactPermission)
}

func TestLoad_PerBindingAuthOverridesFailClosed(t *testing.T) {
	cases := []struct {
		name    string
		build   func(t *testing.T) protoreflect.FileDescriptor
		wantErr string
	}{
		{
			name: "optional_auth on AUTHENTICATED route rejected",
			build: func(t *testing.T) protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/optauth.proto", "test.bad.v1")
				fb.addMessage("Empty")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Empty", ".test.bad.v1.Empty", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{Method: "GET", Path: "/a/1", RequestMode: bladev1.RequestMode_QUERY},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED, OptionalAuth: true},
					}),
				)
				return fb.build(t)
			},
			wantErr: "optional_auth=true",
		},
		{
			name: "optional_auth override on AUTHENTICATED binding rejected",
			build: func(t *testing.T) protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/optauth_b.proto", "test.bad.v1")
				fb.addMessage("Empty")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Empty", ".test.bad.v1.Empty", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:      "GET",
							Path:        "/a/1",
							RequestMode: bladev1.RequestMode_QUERY,
							AdditionalBindings: []*bladev1.HttpBinding{
								{
									Method:         "GET",
									Path:           "/a/2",
									AccessOverride: bladev1.AccessLevel_AUTHENTICATED,
									OptionalAuth:   proto.Bool(true),
								},
							},
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
						Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_EITHER},
					}),
				)
				return fb.build(t)
			},
			wantErr: "optional_auth=true",
		},
		{
			name: "permissions_override on AUTHENTICATED binding rejected",
			build: func(t *testing.T) protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/perm_ov.proto", "test.bad.v1")
				fb.addMessage("Empty")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Empty", ".test.bad.v1.Empty", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:      "GET",
							Path:        "/a/1",
							RequestMode: bladev1.RequestMode_QUERY,
							AdditionalBindings: []*bladev1.HttpBinding{
								{
									Method:              "GET",
									Path:                "/a/2",
									AccessOverride:      bladev1.AccessLevel_AUTHENTICATED,
									PermissionsOverride: []string{"x:y"},
								},
							},
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
						Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_EITHER},
					}),
				)
				return fb.build(t)
			},
			wantErr: "permissions_override",
		},
		{
			name: "access_override PERMISSION without permissions rejected",
			build: func(t *testing.T) protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/noperm_ov.proto", "test.bad.v1")
				fb.addMessage("Empty")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Empty", ".test.bad.v1.Empty", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:      "GET",
							Path:        "/a/1",
							RequestMode: bladev1.RequestMode_QUERY,
							AdditionalBindings: []*bladev1.HttpBinding{
								{
									Method:         "GET",
									Path:           "/a/2",
									AccessOverride: bladev1.AccessLevel_PERMISSION,
								},
							},
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
						Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_EITHER},
					}),
				)
				return fb.build(t)
			},
			wantErr: "requires non-empty auth.permissions",
		},
		{
			name: "access_override PUBLIC with USER rpc.identity rejected",
			build: func(t *testing.T) protoreflect.FileDescriptor {
				fb := newTestFile("test/bad/v1/pub_user.proto", "test.bad.v1")
				fb.addMessage("Empty")
				fb.addService("S", validBaseServiceOpts(),
					methodProto("M1", ".test.bad.v1.Empty", ".test.bad.v1.Empty", &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:      "GET",
							Path:        "/a/1",
							RequestMode: bladev1.RequestMode_QUERY,
							AdditionalBindings: []*bladev1.HttpBinding{
								{
									Method:         "GET",
									Path:           "/a/2",
									AccessOverride: bladev1.AccessLevel_PUBLIC,
								},
							},
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
						Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_USER},
					}),
				)
				return fb.build(t)
			},
			wantErr: "PUBLIC route cannot require rpc.identity=USER",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := contract.Load(tc.build(t))
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestLoad_PlatformTenantErrorProfileBeforeInvokeAndQueryAliases(t *testing.T) {
	fb := newTestFile("test/ext/v1/ext.proto", "test.ext.v1")
	fb.addMessage(
		"QueryReq",
		fieldProto("tenant_id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{
			QueryAliases: []string{"tenantId"},
		}),
	)
	fb.addMessage("EmptyResp")
	fb.addService(
		"ExtService",
		validBaseServiceOpts(),
		methodProto("List", ".test.ext.v1.QueryReq", ".test.ext.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:           "GET",
				Path:             "/blade-ext/list",
				RequestMode:      bladev1.RequestMode_QUERY,
				ResponseMode:     bladev1.ResponseMode_PROTO_JSON,
				ErrorProfile:     bladev1.ErrorProfile_VPN_PLAN,
				BeforeInvokeHook: true,
			},
			Auth: &bladev1.AuthPolicy{
				Access:     bladev1.AccessLevel_AUTHENTICATED,
				TenantMode: bladev1.TenantMode_PLATFORM_ONLY,
			},
		}),
	)
	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)

	routes := reg.HTTPRoutes()
	require.Len(t, routes, 1)
	require.Equal(t, contract.TenantModePlatformOnly, routes[0].EffectiveAuth().TenantMode)
	require.Equal(t, contract.ErrorProfileVPNPlan, routes[0].Binding.ErrorProfile)
	require.True(t, routes[0].Binding.BeforeInvokeHook)
	require.Equal(t, []string{"tenantId"}, routes[0].Method.InputFields[0].QueryAliases)

	t.Run("duplicate query alias rejected", func(t *testing.T) {
		bad := newTestFile("test/bad/v1/dup_alias.proto", "test.bad.v1")
		bad.addMessage(
			"Req",
			fieldProto("tenant_id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{
				QueryAliases: []string{"tenantId", "tenantId"},
			}),
		)
		bad.addMessage("Resp")
		bad.addService("S", validBaseServiceOpts(), methodProto("M", ".test.bad.v1.Req", ".test.bad.v1.Resp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/bad", RequestMode: bladev1.RequestMode_QUERY},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}))
		_, err := contract.Load(bad.build(t))
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate query_aliases")
	})

	t.Run("cross-field query alias collision rejected", func(t *testing.T) {
		bad := newTestFile("test/bad/v1/col_alias.proto", "test.bad.v1")
		bad.addMessage(
			"Req",
			fieldProto("tenant_id", 1, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", &bladev1.FieldOptions{
				QueryAliases: []string{"name"},
			}),
			fieldProto("name", 2, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", nil),
		)
		bad.addMessage("Resp")
		bad.addService("S", validBaseServiceOpts(), methodProto("M", ".test.bad.v1.Req", ".test.bad.v1.Resp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{Method: "GET", Path: "/bad", RequestMode: bladev1.RequestMode_QUERY},
			Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
		}))
		_, err := contract.Load(bad.build(t))
		require.Error(t, err)
		require.Contains(t, err.Error(), "collides with query_aliases")
	})
}

func BenchmarkFieldsOf(b *testing.B) {
	desc := bladev1.File_api_proto_blade_v1_contract_proto.Messages().ByName("MethodOptions")
	if desc == nil {
		b.Fatal("missing MethodOptions descriptor")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = contract.FieldsOf(desc)
	}
}
