// Package rpc 验证服务端声明式契约分级鉴权拦截器的启动校验、身份核验、Fail-Closed 与实时授权行为。
package rpc

import (
	"bytes"
	"context"
	"math"
	"net"
	"slices"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

type contractTestFileBuilder struct {
	fdp *descriptorpb.FileDescriptorProto
}

func newContractTestFile(fileName, pkg string) *contractTestFileBuilder {
	return &contractTestFileBuilder{
		fdp: &descriptorpb.FileDescriptorProto{
			Name:       proto.String(fileName),
			Package:    proto.String(pkg),
			Syntax:     proto.String("proto3"),
			Dependency: []string{"api/proto/blade/v1/contract.proto"},
		},
	}
}

func (b *contractTestFileBuilder) addMessage(name string, fields ...*descriptorpb.FieldDescriptorProto) {
	b.fdp.MessageType = append(b.fdp.MessageType, &descriptorpb.DescriptorProto{
		Name:  proto.String(name),
		Field: fields,
	})
}

func contractTestField(name string, num int32, typ descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
	f := &descriptorpb.FieldDescriptorProto{
		Name:   proto.String(name),
		Number: proto.Int32(num),
		Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		Type:   typ.Enum(),
	}
	if typeName != "" {
		f.TypeName = proto.String(typeName)
	}
	return f
}

func contractTestMethod(name, inputType, outputType string, opts *bladev1.MethodOptions) *descriptorpb.MethodDescriptorProto {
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

func (b *contractTestFileBuilder) addService(name string, svcOpts *bladev1.ServiceOptions, methods ...*descriptorpb.MethodDescriptorProto) {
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
}

func (b *contractTestFileBuilder) build(t *testing.T) protoreflect.FileDescriptor {
	t.Helper()
	files := &protoregistry.Files{}
	require.NoError(t, files.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	fd, err := protodesc.NewFile(b.fdp, files)
	require.NoError(t, err)
	return fd
}

func buildContractTestRegistry(t *testing.T) (*contract.Registry, protoreflect.FileDescriptor) {
	t.Helper()
	fb := newContractTestFile("test/v1/contract_auth.proto", "test.v1")
	fb.addMessage("NestedTarget",
		contractTestField("user_id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, ""),
	)
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addMessage("StringTargetReq",
		contractTestField("owner_id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, ""),
	)
	fb.addMessage("IntTargetReq",
		contractTestField("owner_id", 1, descriptorpb.FieldDescriptorProto_TYPE_INT64, ""),
	)
	fb.addMessage("UintTargetReq",
		contractTestField("owner_id", 1, descriptorpb.FieldDescriptorProto_TYPE_UINT64, ""),
	)
	fb.addMessage("NestedTargetReq",
		contractTestField("target", 1, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".test.v1.NestedTarget"),
	)

	fb.addService("RealtimeService",
		&bladev1.ServiceOptions{
			LogicalService:     "commerce",
			DefaultRpcScope:    "blade.rpc.commerce.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
			DefaultHttpProfile: &bladev1.HttpProfile{
				TenantMode: bladev1.TenantMode_COMMERCE_FIXED,
			},
		},
		contractTestMethod("CheckAll", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:         bladev1.AccessLevel_PERMISSION,
				Permissions:    []string{"commerce:order:view", "commerce:order:export"},
				PermissionMode: bladev1.PermissionMode_ALL,
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
		contractTestMethod("CheckAny", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:         bladev1.AccessLevel_PERMISSION,
				Permissions:    []string{"commerce:item:edit", "commerce:item:admin"},
				PermissionMode: bladev1.PermissionMode_ANY,
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
		contractTestMethod("AdjustStringTarget", ".test.v1.StringTargetReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"commerce:asset:adjust"},
				TargetUserField: "owner_id",
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
		contractTestMethod("AdjustIntTarget", ".test.v1.IntTargetReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"commerce:asset:adjust"},
				TargetUserField: "owner_id",
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
		contractTestMethod("AdjustUintTarget", ".test.v1.UintTargetReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"commerce:asset:adjust"},
				TargetUserField: "owner_id",
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
		contractTestMethod("AdjustNestedTarget", ".test.v1.NestedTargetReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"commerce:asset:adjust"},
				TargetUserField: "target.user_id",
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
		contractTestMethod("MyProfile", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access: bladev1.AccessLevel_AUTHENTICATED,
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
		contractTestMethod("PublicCatalog", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access: bladev1.AccessLevel_PUBLIC,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_EITHER,
				Callers:  []string{"gateway"},
			},
		}),
		contractTestMethod("NotifyPayment", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PUBLIC,
				BackendAuthMode: bladev1.BackendAuthMode_GATEWAY_DELEGATED,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_MACHINE,
				Callers:  []string{"gateway"},
			},
		}),
		contractTestMethod("EitherPermission", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:      bladev1.AccessLevel_PERMISSION,
				Permissions: []string{"commerce:either:op"},
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_EITHER,
				Callers:  []string{"gateway"},
			},
		}),
	)

	fb.addService("DelegatedService",
		&bladev1.ServiceOptions{
			LogicalService:     "desk",
			DefaultRpcScope:    "blade.rpc.desk.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
			DefaultHttpProfile: &bladev1.HttpProfile{
				TenantMode: bladev1.TenantMode_REQUIRED,
			},
		},
		contractTestMethod("ListNotices", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:      bladev1.AccessLevel_PERMISSION,
				Permissions: []string{"desk:notice:view"},
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
	)

	fb.addService("MixedService",
		&bladev1.ServiceOptions{
			LogicalService:     "vpn",
			DefaultRpcScope:    "blade.rpc.vpn.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
		},
		contractTestMethod("OverrideRealtime", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:          bladev1.AccessLevel_PERMISSION,
				Permissions:     []string{"vpn:override:run"},
				BackendAuthMode: bladev1.BackendAuthMode_REALTIME_RESOLVE,
			},
			Rpc: &bladev1.RpcPolicy{Callers: []string{"gateway"}},
		}),
	)

	fb.addService("InternalService",
		&bladev1.ServiceOptions{
			LogicalService:     "vpn",
			DefaultRpcScope:    "blade.rpc.vpn.fulfillment",
			DefaultRpcIdentity: bladev1.RpcIdentity_MACHINE,
			GatewayExposed:     false,
			BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
		},
		contractTestMethod("SubmitJob", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Rpc: &bladev1.RpcPolicy{
				Callers: []string{"commerce"},
			},
		}),
	)

	fd := fb.build(t)
	reg, err := contract.Load(fd)
	require.NoError(t, err)
	return reg, fd
}

type fakeContractAuthorizer struct {
	calls        int
	gotPerms     []string
	gotMode      contract.PermissionMode
	gotTarget    snowflake.ID
	gotClaims    *jwt.BladeClaims
	gotTenant    string
	fn           func(ctx context.Context, permissions []string, mode contract.PermissionMode, targetUserID snowflake.ID) (context.Context, snowflake.ID, error)
	returnDept   snowflake.ID
	returnErr    error
	returnScope  database.DataScope
	mutateClaims func(*jwt.BladeClaims)
}

func (f *fakeContractAuthorizer) Authorize(ctx context.Context, permissions []string, mode contract.PermissionMode, targetUserID snowflake.ID) (context.Context, snowflake.ID, error) {
	f.calls++
	f.gotPerms = slices.Clone(permissions)
	f.gotMode = mode
	f.gotTarget = targetUserID
	if c := jwt.FromClaims(ctx); c != nil {
		cp := *c
		f.gotClaims = &cp
	}
	f.gotTenant = tenant.FromTenant(ctx)
	if f.fn != nil {
		return f.fn(ctx, permissions, mode, targetUserID)
	}
	if f.returnErr != nil {
		return ctx, 0, f.returnErr
	}
	scope := f.returnScope
	if scope.Type == 0 {
		scope = database.DataScope{Type: database.DataScopeUnion, UserID: f.gotClaims.UserID, DeptID: 81, DeptIDs: []int64{81, 82}, IncludeSelf: true}
	}
	nextClaims := *f.gotClaims
	nextClaims.DeptID = 81
	if f.mutateClaims != nil {
		f.mutateClaims(&nextClaims)
	}
	nextCtx := database.WithDataScope(jwt.WithClaims(ctx, &nextClaims), scope)
	return nextCtx, f.returnDept, nil
}

func newDynamicMessage(t *testing.T, fd protoreflect.FileDescriptor, msgName string, fields map[string]any) *dynamicpb.Message {
	t.Helper()
	md := fd.Messages().ByName(protoreflect.Name(msgName))
	require.NotNil(t, md)
	msg := dynamicpb.NewMessage(md)
	for k, v := range fields {
		fdesc := md.Fields().ByName(protoreflect.Name(k))
		require.NotNil(t, fdesc)
		switch val := v.(type) {
		case string:
			msg.Set(fdesc, protoreflect.ValueOfString(val))
		case int64:
			msg.Set(fdesc, protoreflect.ValueOfInt64(val))
		case uint64:
			msg.Set(fdesc, protoreflect.ValueOfUint64(val))
		case *dynamicpb.Message:
			msg.Set(fdesc, protoreflect.ValueOfMessage(val.ProtoReflect()))
		default:
			t.Fatalf("unsupported test field value %T", v)
		}
	}
	return msg
}

func TestContractAuthStartupValidation(t *testing.T) {
	reg, _ := buildContractTestRegistry(t)
	authz := &fakeContractAuthorizer{}

	t.Run("nil registry", func(t *testing.T) {
		_, err := NewContractAuthInterceptor(ContractAuthOptions{
			Services:   []string{"test.v1.DelegatedService"},
			Authorizer: authz,
		})
		require.Error(t, err)
	})

	t.Run("empty services", func(t *testing.T) {
		_, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry:   reg,
			Authorizer: authz,
		})
		require.Error(t, err)
	})

	t.Run("blank or padded service name", func(t *testing.T) {
		for _, svc := range []string{"", "   ", " test.v1.DelegatedService"} {
			_, err := NewContractAuthInterceptor(ContractAuthOptions{
				Registry:   reg,
				Services:   []string{svc},
				Authorizer: authz,
			})
			require.Error(t, err)
		}
	})

	t.Run("unknown service", func(t *testing.T) {
		_, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry:   reg,
			Services:   []string{"test.v1.UnknownService"},
			Authorizer: authz,
		})
		require.Error(t, err)
	})

	t.Run("invalid fixed tenant", func(t *testing.T) {
		for _, ft := range []string{" ", "bad:tenant", "too-long-tenant-id"} {
			_, err := NewContractAuthInterceptor(ContractAuthOptions{
				Registry:    reg,
				Services:    []string{"test.v1.DelegatedService"},
				FixedTenant: ft,
			})
			require.Error(t, err)
		}
	})

	t.Run("realtime resolve service missing authorizer", func(t *testing.T) {
		_, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry: reg,
			Services: []string{"test.v1.RealtimeService"},
		})
		require.Error(t, err)
	})

	t.Run("method level realtime resolve override missing authorizer", func(t *testing.T) {
		_, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry: reg,
			Services: []string{"test.v1.MixedService"},
		})
		require.Error(t, err)
	})

	t.Run("typed nil authorizer rejected", func(t *testing.T) {
		var typedNil *fakeContractAuthorizer
		_, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry:   reg,
			Services:   []string{"test.v1.RealtimeService"},
			Authorizer: typedNil,
		})
		require.Error(t, err)
	})

	t.Run("gateway delegated allows nil authorizer and deduplicates services", func(t *testing.T) {
		ic, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry: reg,
			Services: []string{"test.v1.DelegatedService", "test.v1.DelegatedService"},
		})
		require.NoError(t, err)
		require.NotNil(t, ic)
	})
}

func TestContractAuthHealthAndFailClosed(t *testing.T) {
	reg, _ := buildContractTestRegistry(t)
	authz := &fakeContractAuthorizer{}

	var logBuf bytes.Buffer
	prev := logx.Reset()
	logx.SetWriter(logx.NewWriter(&logBuf))
	t.Cleanup(func() { logx.SetWriter(prev) })

	ic, err := NewContractAuthInterceptor(ContractAuthOptions{
		Registry:    reg,
		Services:    []string{"test.v1.RealtimeService"},
		FixedTenant: "000000",
		Authorizer:  authz,
	})
	require.NoError(t, err)

	for _, healthMethod := range []string{"/grpc.health.v1.Health/Check", "/grpc.health.v1.Health/Watch"} {
		called := false
		_, err = ic(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: healthMethod}, func(ctx context.Context, req any) (any, error) {
			called = true
			return "ok", nil
		})
		require.NoError(t, err)
		require.True(t, called)
	}
	require.Equal(t, 0, authz.calls)

	const secretToken = "Bearer super-secret-jwt-should-not-leak"
	for _, tc := range []struct {
		name   string
		method string
	}{
		{name: "undeclared method in protected service", method: "/test.v1.RealtimeService/UndeclaredMethod"},
		{name: "method in other service not configured", method: "/test.v1.DelegatedService/ListNotices"},
		{name: "malformed full method", method: "not-a-grpc-method"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logBuf.Reset()
			md := metadata.Pairs(
				authorizationMD, secretToken,
				MetadataTenantID, "000000",
				MetadataUserID, "7",
			)
			ctx := metadata.NewIncomingContext(t.Context(), md)
			handlerCalled := false
			_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: tc.method}, func(ctx context.Context, req any) (any, error) {
				handlerCalled = true
				return nil, nil
			})
			require.False(t, handlerCalled)
			require.Equal(t, codes.PermissionDenied, status.Code(err))
			logged := logBuf.String()
			require.Contains(t, logged, `"reason":"unregistered_method"`)
			require.Contains(t, logged, `"direction":"incoming"`)
			require.Contains(t, logged, tc.method)
			require.NotContains(t, logged, secretToken)
		})
	}
}

func TestContractAuthMachineIdentity(t *testing.T) {
	reg, _ := buildContractTestRegistry(t)
	authz := &fakeContractAuthorizer{}

	ic, err := NewContractAuthInterceptor(ContractAuthOptions{
		Registry:    reg,
		Services:    []string{"test.v1.RealtimeService", "test.v1.InternalService"},
		FixedTenant: "000000",
		Authorizer:  authz,
	})
	require.NoError(t, err)

	notifyMethod := "/test.v1.RealtimeService/NotifyPayment"
	internalMethod := "/test.v1.InternalService/SubmitJob"

	t.Run("allowed gateway caller succeeds", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "000000")
		ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway")
		var gotTenant string
		var gotClaims *jwt.BladeClaims
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: notifyMethod}, func(ctx context.Context, req any) (any, error) {
			gotTenant = tenant.FromTenant(ctx)
			gotClaims = jwt.FromClaims(ctx)
			return "ok", nil
		})
		require.NoError(t, err)
		require.Equal(t, "000000", gotTenant)
		require.Nil(t, gotClaims)
		require.Equal(t, 0, authz.calls)
	})

	t.Run("non-gateway allowed caller succeeds and gateway rejected on non-exposed service", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "000000")
		ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "commerce")
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: internalMethod}, func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		})
		require.NoError(t, err)

		gwCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway")
		_, err = ic(gwCtx, nil, &grpc.UnaryServerInfo{FullMethod: internalMethod}, func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("missing or forbidden machine caller rejected", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "000000")
		_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: notifyMethod}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "evil")
		_, err = ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: notifyMethod}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("forged user metadata or pre-existing claims rejected", func(t *testing.T) {
		for _, pair := range [][]string{
			{MetadataUserID, "7"},
			{MetadataUserID, ""},
			{MetadataRoleName, ""},
			{MetadataAccount, "admin"},
		} {
			md := metadata.Pairs(MetadataTenantID, "000000", pair[0], pair[1])
			ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway")
			_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: notifyMethod}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, codes.PermissionDenied, status.Code(err), pair)
		}

		md := metadata.Pairs(MetadataTenantID, "000000")
		ctx := jwt.WithClaims(context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway"), &jwt.BladeClaims{UserID: 7, TenantID: "000000"})
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: notifyMethod}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("missing duplicate invalid or mismatched tenant rejected", func(t *testing.T) {
		cases := []metadata.MD{
			metadata.MD{},
			metadata.Pairs(MetadataTenantID, ""),
			metadata.Pairs(MetadataTenantID, "bad:tenant"),
			metadata.Pairs(MetadataTenantID, "000000", MetadataTenantID, "000000"),
			metadata.Pairs(MetadataTenantID, "other"),
		}
		for _, md := range cases {
			ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway")
			_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: notifyMethod}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, codes.PermissionDenied, status.Code(err), md)
		}
	})
}

func TestContractAuthUserIdentityAndDelegatedMode(t *testing.T) {
	reg, _ := buildContractTestRegistry(t)
	authz := &fakeContractAuthorizer{}

	ic, err := NewContractAuthInterceptor(ContractAuthOptions{
		Registry:    reg,
		Services:    []string{"test.v1.RealtimeService", "test.v1.DelegatedService"},
		FixedTenant: "shop",
		Authorizer:  authz,
	})
	require.NoError(t, err)

	delegatedMethod := "/test.v1.DelegatedService/ListNotices"
	realtimeProfileMethod := "/test.v1.RealtimeService/MyProfile"

	t.Run("tenant header errors return Unauthenticated", func(t *testing.T) {
		for _, md := range []metadata.MD{
			metadata.Pairs(MetadataUserID, "7"),
			metadata.Pairs(MetadataTenantID, "", MetadataUserID, "7"),
			metadata.Pairs(MetadataTenantID, "bad:tenant", MetadataUserID, "7"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataTenantID, "shop", MetadataUserID, "7"),
		} {
			_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: delegatedMethod}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, codes.Unauthenticated, status.Code(err), md)
		}
	})

	t.Run("user identity errors return Unauthenticated", func(t *testing.T) {
		for _, md := range []metadata.MD{
			metadata.Pairs(MetadataTenantID, "shop"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, ""),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "0"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "-1"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "007"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "+7"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "abc"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "7", MetadataUserID, "8"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "7", MetadataAccount, "a", MetadataAccount, "b"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "7", MetadataDeptID, "-1"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "7", MetadataDeptID, "007"),
			metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "7", MetadataDeptID, "abc"),
		} {
			_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: delegatedMethod}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, codes.Unauthenticated, status.Code(err), md)
		}
	})

	t.Run("fixed tenant mismatch returns PermissionDenied", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "other", MetadataUserID, "7")
		_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: delegatedMethod}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("forbidden machine caller on USER method returns PermissionDenied", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "7")
		ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "other-service")
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: delegatedMethod}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("GATEWAY_DELEGATED skips Authorizer and injects full BladeClaims", func(t *testing.T) {
		md := metadata.Pairs(
			MetadataTenantID, "shop",
			MetadataUserID, "101",
			MetadataDeptID, "202",
			MetadataRoleID, "1,2",
			MetadataRoleName, "admin%2Ceditor",
			MetadataAccount, "alice",
			MetadataUserName, "Alice+Wang",
			MetadataNickName, "Ali",
		)
		var gotTenant string
		var gotClaims *jwt.BladeClaims
		_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: delegatedMethod}, func(ctx context.Context, req any) (any, error) {
			gotTenant = tenant.FromTenant(ctx)
			gotClaims = jwt.FromClaims(ctx)
			return "ok", nil
		})
		require.NoError(t, err)
		require.Equal(t, 0, authz.calls)
		require.Equal(t, "shop", gotTenant)
		require.NotNil(t, gotClaims)
		require.Equal(t, int64(101), gotClaims.UserID)
		require.Equal(t, int64(202), gotClaims.DeptID)
		require.Equal(t, "1,2", gotClaims.RoleID)
		require.Equal(t, "admin,editor", gotClaims.RoleName)
		require.Equal(t, "alice", gotClaims.Account)
		require.Equal(t, "Alice Wang", gotClaims.UserName)
		require.Equal(t, "Ali", gotClaims.NickName)
	})

	t.Run("REALTIME_RESOLVE non-PERMISSION skips Authorizer and omits untrusted dept or role", func(t *testing.T) {
		md := metadata.Pairs(
			MetadataTenantID, "shop",
			MetadataUserID, "101",
			MetadataDeptID, "999",
			MetadataRoleID, "9",
			MetadataRoleName, "forged-admin",
			MetadataAccount, "alice",
		)
		var gotClaims *jwt.BladeClaims
		_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: realtimeProfileMethod}, func(ctx context.Context, req any) (any, error) {
			gotClaims = jwt.FromClaims(ctx)
			return "ok", nil
		})
		require.NoError(t, err)
		require.Equal(t, 0, authz.calls)
		require.NotNil(t, gotClaims)
		require.Equal(t, int64(101), gotClaims.UserID)
		require.Equal(t, int64(0), gotClaims.DeptID)
		require.Equal(t, "", gotClaims.RoleID)
		require.Equal(t, "", gotClaims.RoleName)
	})
}

func TestContractAuthEitherIdentity(t *testing.T) {
	reg, _ := buildContractTestRegistry(t)
	authz := &fakeContractAuthorizer{returnDept: 55}

	ic, err := NewContractAuthInterceptor(ContractAuthOptions{
		Registry:   reg,
		Services:   []string{"test.v1.RealtimeService"},
		Authorizer: authz,
	})
	require.NoError(t, err)

	publicEither := "/test.v1.RealtimeService/PublicCatalog"
	permEither := "/test.v1.RealtimeService/EitherPermission"

	t.Run("machine caller without user metadata succeeds on PUBLIC EITHER", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "000000")
		ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway")
		var gotClaims *jwt.BladeClaims
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: publicEither}, func(ctx context.Context, req any) (any, error) {
			gotClaims = jwt.FromClaims(ctx)
			return "ok", nil
		})
		require.NoError(t, err)
		require.Nil(t, gotClaims)
		require.Equal(t, 0, authz.calls)
	})

	t.Run("user metadata succeeds on PUBLIC EITHER", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "000000", MetadataUserID, "7")
		ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway")
		var gotClaims *jwt.BladeClaims
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: publicEither}, func(ctx context.Context, req any) (any, error) {
			gotClaims = jwt.FromClaims(ctx)
			return "ok", nil
		})
		require.NoError(t, err)
		require.NotNil(t, gotClaims)
		require.Equal(t, int64(7), gotClaims.UserID)
	})

	t.Run("anonymous rejected", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "000000")
		_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: publicEither}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("machine caller with invalid user metadata rejected on USER path", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "000000", MetadataRoleName, "")
		ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway")
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: publicEither}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
	})

	t.Run("machine-only call to REALTIME_RESOLVE PERMISSION rejected", func(t *testing.T) {
		md := metadata.Pairs(MetadataTenantID, "000000")
		ctx := context.WithValue(metadata.NewIncomingContext(t.Context(), md), machineCallerKey{}, "gateway")
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: permEither}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.Equal(t, 0, authz.calls)
	})
}

func TestContractAuthRealtimeResolveAndTargetUser(t *testing.T) {
	reg, fd := buildContractTestRegistry(t)
	userMD := metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "7")

	t.Run("PermissionMode ALL and ANY forwarded with DataScope and TargetDept", func(t *testing.T) {
		authz := &fakeContractAuthorizer{returnDept: 82}
		ic, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry:    reg,
			Services:    []string{"test.v1.RealtimeService"},
			FixedTenant: "shop",
			Authorizer:  authz,
		})
		require.NoError(t, err)

		var gotScope database.DataScope
		var gotScopeOK bool
		var gotDept snowflake.ID
		var gotClaims *jwt.BladeClaims

		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/CheckAll"}, func(ctx context.Context, req any) (any, error) {
			gotScope, gotScopeOK = database.FromDataScope(ctx)
			gotDept = TargetDeptFromContext(ctx)
			gotClaims = jwt.FromClaims(ctx)
			return "ok", nil
		})
		require.NoError(t, err)
		require.Equal(t, []string{"commerce:order:view", "commerce:order:export"}, authz.gotPerms)
		require.Equal(t, contract.PermissionModeAll, authz.gotMode)
		require.Equal(t, snowflake.ID(0), authz.gotTarget)
		require.True(t, gotScopeOK)
		require.Equal(t, database.DataScopeUnion, gotScope.Type)
		require.Equal(t, snowflake.ID(82), gotDept)
		require.Equal(t, int64(81), gotClaims.DeptID)

		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/CheckAny"}, func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		})
		require.NoError(t, err)
		require.Equal(t, []string{"commerce:item:edit", "commerce:item:admin"}, authz.gotPerms)
		require.Equal(t, contract.PermissionModeAny, authz.gotMode)
	})

	t.Run("target_user_field extraction across string int uint and nested paths", func(t *testing.T) {
		authz := &fakeContractAuthorizer{returnDept: 91}
		ic, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry:   reg,
			Services:   []string{"test.v1.RealtimeService"},
			Authorizer: authz,
		})
		require.NoError(t, err)

		// Empty string -> 0
		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), newDynamicMessage(t, fd, "StringTargetReq", nil), &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustStringTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.NoError(t, err)
		require.Equal(t, snowflake.ID(0), authz.gotTarget)

		// Valid string -> 88
		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), newDynamicMessage(t, fd, "StringTargetReq", map[string]any{"owner_id": "88"}), &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustStringTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.NoError(t, err)
		require.Equal(t, snowflake.ID(88), authz.gotTarget)

		// Valid int64 -> 99
		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), newDynamicMessage(t, fd, "IntTargetReq", map[string]any{"owner_id": int64(99)}), &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustIntTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.NoError(t, err)
		require.Equal(t, snowflake.ID(99), authz.gotTarget)

		// Unset nested submessage -> 0
		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), newDynamicMessage(t, fd, "NestedTargetReq", nil), &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustNestedTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.NoError(t, err)
		require.Equal(t, snowflake.ID(0), authz.gotTarget)

		// Set nested submessage -> 123
		nested := newDynamicMessage(t, fd, "NestedTarget", map[string]any{"user_id": "123"})
		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), newDynamicMessage(t, fd, "NestedTargetReq", map[string]any{"target": nested}), &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustNestedTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.NoError(t, err)
		require.Equal(t, snowflake.ID(123), authz.gotTarget)

		// Typed-nil proto message -> 0
		var nilMsg *dynamicpb.Message
		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), nilMsg, &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustStringTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.NoError(t, err)
		require.Equal(t, snowflake.ID(0), authz.gotTarget)
	})

	t.Run("invalid target_user_field returns InvalidArgument without calling Authorizer", func(t *testing.T) {
		authz := &fakeContractAuthorizer{}
		ic, err := NewContractAuthInterceptor(ContractAuthOptions{
			Registry:   reg,
			Services:   []string{"test.v1.RealtimeService"},
			Authorizer: authz,
		})
		require.NoError(t, err)

		for _, badStr := range []string{"abc", "0", "-1", "007", "+8"} {
			_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), newDynamicMessage(t, fd, "StringTargetReq", map[string]any{"owner_id": badStr}), &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustStringTarget"}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, codes.InvalidArgument, status.Code(err), badStr)
		}

		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), newDynamicMessage(t, fd, "IntTargetReq", map[string]any{"owner_id": int64(-5)}), &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustIntTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err))

		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), newDynamicMessage(t, fd, "UintTargetReq", map[string]any{"owner_id": uint64(math.MaxInt64) + 1}), &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustUintTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err))

		_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), "not-a-proto-message", &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/AdjustStringTarget"}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.Equal(t, 0, authz.calls)
	})

	t.Run("Authorizer error preserved verbatim and sanitized in logs", func(t *testing.T) {
		var logBuf bytes.Buffer
		prev := logx.Reset()
		logx.SetWriter(logx.NewWriter(&logBuf))
		t.Cleanup(func() { logx.SetWriter(prev) })

		const sensitiveErr = "internal-secret-err-detail"
		for _, code := range []codes.Code{codes.PermissionDenied, codes.Unavailable, codes.Unauthenticated} {
			logBuf.Reset()
			authz := &fakeContractAuthorizer{returnErr: status.Error(code, sensitiveErr)}
			ic, err := NewContractAuthInterceptor(ContractAuthOptions{
				Registry:   reg,
				Services:   []string{"test.v1.RealtimeService"},
				Authorizer: authz,
			})
			require.NoError(t, err)

			_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/CheckAll"}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, code, status.Code(err))
			require.Equal(t, sensitiveErr, status.Convert(err).Message())
			require.Contains(t, logBuf.String(), `"reason":"authorizer_denied"`)
			require.NotContains(t, logBuf.String(), sensitiveErr)
		}
	})

	t.Run("invalid Authorizer return context fails closed", func(t *testing.T) {
		cases := []struct {
			name string
			fn   func(ctx context.Context, permissions []string, mode contract.PermissionMode, targetUserID snowflake.ID) (context.Context, snowflake.ID, error)
		}{
			{
				name: "nil context",
				fn: func(ctx context.Context, _ []string, _ contract.PermissionMode, _ snowflake.ID) (context.Context, snowflake.ID, error) {
					return nil, 0, nil
				},
			},
			{
				name: "missing DataScope",
				fn: func(ctx context.Context, _ []string, _ contract.PermissionMode, _ snowflake.ID) (context.Context, snowflake.ID, error) {
					return ctx, 0, nil
				},
			},
			{
				name: "zero DataScope type",
				fn: func(ctx context.Context, _ []string, _ contract.PermissionMode, _ snowflake.ID) (context.Context, snowflake.ID, error) {
					return database.WithDataScope(ctx, database.DataScope{}), 0, nil
				},
			},
			{
				name: "mismatched UserID",
				fn: func(ctx context.Context, _ []string, _ contract.PermissionMode, _ snowflake.ID) (context.Context, snowflake.ID, error) {
					c := *jwt.FromClaims(ctx)
					c.UserID = 999
					return database.WithDataScope(jwt.WithClaims(ctx, &c), database.DataScope{Type: database.DataScopeAll}), 0, nil
				},
			},
			{
				name: "mismatched TenantID in tenant context",
				fn: func(ctx context.Context, _ []string, _ contract.PermissionMode, _ snowflake.ID) (context.Context, snowflake.ID, error) {
					return database.WithDataScope(tenant.WithTenant(ctx, "other"), database.DataScope{Type: database.DataScopeAll}), 0, nil
				},
			},
			{
				name: "negative targetDept",
				fn: func(ctx context.Context, _ []string, _ contract.PermissionMode, _ snowflake.ID) (context.Context, snowflake.ID, error) {
					return database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), -1, nil
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				authz := &fakeContractAuthorizer{fn: tc.fn}
				ic, err := NewContractAuthInterceptor(ContractAuthOptions{
					Registry:   reg,
					Services:   []string{"test.v1.RealtimeService"},
					Authorizer: authz,
				})
				require.NoError(t, err)

				handlerCalled := false
				_, err = ic(metadata.NewIncomingContext(t.Context(), userMD), nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.RealtimeService/CheckAll"}, func(ctx context.Context, req any) (any, error) {
					handlerCalled = true
					return nil, nil
				})
				require.False(t, handlerCalled)
				require.Equal(t, codes.PermissionDenied, status.Code(err))
			})
		}
	})

	require.Equal(t, snowflake.ID(0), TargetDeptFromContext(nil))
	require.Equal(t, snowflake.ID(0), TargetDeptFromContext(t.Context()))
}

func TestContractAuthWithServerUnaryInterceptorEndToEnd(t *testing.T) {
	reg, fd := buildContractTestRegistry(t)
	authz := &fakeContractAuthorizer{returnDept: 77}

	ic, err := NewContractAuthInterceptor(ContractAuthOptions{
		Registry:    reg,
		Services:    []string{"test.v1.RealtimeService"},
		FixedTenant: "shop",
		Authorizer:  authz,
	})
	require.NoError(t, err)

	var (
		capturedTenant string
		capturedUserID int64
		capturedDeptID int64
		capturedScope  database.DataScope
		capturedTarget snowflake.ID
	)

	srv := NewServer(grpc.ChainUnaryInterceptor(ic))
	adjustDesc := fd.Services().ByName("RealtimeService").Methods().ByName("AdjustStringTarget")
	respDesc := adjustDesc.Output()
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.v1.RealtimeService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "AdjustStringTarget",
				Handler: func(s any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					in := dynamicpb.NewMessage(adjustDesc.Input())
					if err := dec(in); err != nil {
						return nil, err
					}
					handler := func(innerCtx context.Context, req any) (any, error) {
						capturedTenant = tenant.FromTenant(innerCtx)
						if c := jwt.FromClaims(innerCtx); c != nil {
							capturedUserID = c.UserID
							capturedDeptID = c.DeptID
						}
						capturedScope, _ = database.FromDataScope(innerCtx)
						capturedTarget = TargetDeptFromContext(innerCtx)
						return dynamicpb.NewMessage(respDesc), nil
					}
					return interceptor(ctx, in, &grpc.UnaryServerInfo{
						Server:     s,
						FullMethod: "/test.v1.RealtimeService/AdjustStringTarget",
					}, handler)
				},
			},
		},
	}, struct{}{})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	method := "/test.v1.RealtimeService/AdjustStringTarget"
	reqMsg := newDynamicMessage(t, fd, "StringTargetReq", map[string]any{"owner_id": "88"})

	// 1. Missing blade-tenant-id: ServerUnaryInterceptor falls back to "000000", but ContractAuthInterceptor MUST still reject!
	ctxNoTenant := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(MetadataUserID, "7"))
	err = conn.Invoke(ctxNoTenant, method, reqMsg, dynamicpb.NewMessage(respDesc))
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 2. Invalid blade-user-id with non-empty blade-account: ServerUnaryInterceptor builds claims with UserID=0, ContractAuthInterceptor MUST reject!
	ctxBadUser := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "abc", MetadataAccount, "alice"))
	err = conn.Invoke(ctxBadUser, method, reqMsg, dynamicpb.NewMessage(respDesc))
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 3. Valid call passes ServerUnaryInterceptor -> ContractAuthInterceptor -> Authorizer -> handler!
	ctxValid := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(MetadataTenantID, "shop", MetadataUserID, "7", MetadataDeptID, "999"))
	err = conn.Invoke(ctxValid, method, reqMsg, dynamicpb.NewMessage(respDesc))
	require.NoError(t, err)
	require.Equal(t, "shop", capturedTenant)
	require.Equal(t, int64(7), capturedUserID)
	require.Equal(t, int64(81), capturedDeptID)
	require.Equal(t, database.DataScopeUnion, capturedScope.Type)
	require.Equal(t, snowflake.ID(77), capturedTarget)
	require.Equal(t, snowflake.ID(88), authz.gotTarget)
}

func TestContractAuthInternalOnlyMethodOnGatewayExposedService(t *testing.T) {
	fb := newContractTestFile("test/v1/internal_on_exposed.proto", "test.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addService("ExposedService",
		&bladev1.ServiceOptions{
			LogicalService:     "commerce",
			DefaultRpcScope:    "blade.rpc.commerce.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
			DefaultHttpProfile: &bladev1.HttpProfile{
				TenantMode: bladev1.TenantMode_COMMERCE_FIXED,
			},
		},
		contractTestMethod("InternalSettle", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access: bladev1.AccessLevel_PUBLIC,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_MACHINE,
				Callers:  []string{"vpn"},
			},
		}),
		contractTestMethod("InternalUserOnly", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access: bladev1.AccessLevel_AUTHENTICATED,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_USER,
				Callers:  []string{"vpn"},
			},
		}),
		contractTestMethod("HTTPWithNonGatewayCaller", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Http: &bladev1.HttpBinding{
				Method:      "POST",
				Path:        "/blade-commerce/exposed/op",
				RequestMode: bladev1.RequestMode_JSON_STRICT,
			},
			Auth: &bladev1.AuthPolicy{
				Access: bladev1.AccessLevel_PUBLIC,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_MACHINE,
				Callers:  []string{"vpn"},
			},
		}),
		contractTestMethod("InternalExplicitGateway", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access: bladev1.AccessLevel_PUBLIC,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_MACHINE,
				Callers:  []string{"vpn", "gateway"},
			},
		}),
	)

	fd := fb.build(t)
	reg, err := contract.Load(fd)
	require.NoError(t, err)

	ic, err := NewContractAuthInterceptor(ContractAuthOptions{
		Registry:    reg,
		Services:    []string{"test.v1.ExposedService"},
		FixedTenant: "000000",
	})
	require.NoError(t, err)

	machineMD := metadata.Pairs(MetadataTenantID, "000000")
	userMD := metadata.Pairs(MetadataTenantID, "000000", MetadataUserID, "101")

	t.Run("internal-only machine method rejects gateway and allows vpn", func(t *testing.T) {
		gwCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), machineMD), machineCallerKey{}, "gateway")
		called := false
		_, err := ic(gwCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.ExposedService/InternalSettle"}, func(ctx context.Context, req any) (any, error) {
			called = true
			return "ok", nil
		})
		require.False(t, called)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		vpnCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), machineMD), machineCallerKey{}, "vpn")
		_, err = ic(vpnCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.ExposedService/InternalSettle"}, func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		})
		require.NoError(t, err)
	})

	t.Run("internal-only user method rejects gateway caller and allows vpn", func(t *testing.T) {
		gwCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), userMD), machineCallerKey{}, "gateway")
		called := false
		_, err := ic(gwCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.ExposedService/InternalUserOnly"}, func(ctx context.Context, req any) (any, error) {
			called = true
			return "ok", nil
		})
		require.False(t, called)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		vpnCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), userMD), machineCallerKey{}, "vpn")
		_, err = ic(vpnCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.ExposedService/InternalUserOnly"}, func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		})
		require.NoError(t, err)
	})

	t.Run("gateway allowed when HasHTTP or explicit gateway", func(t *testing.T) {
		for _, method := range []string{
			"/test.v1.ExposedService/HTTPWithNonGatewayCaller",
			"/test.v1.ExposedService/InternalExplicitGateway",
		} {
			gwCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), machineMD), machineCallerKey{}, "gateway")
			_, err := ic(gwCtx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, req any) (any, error) {
				return "ok", nil
			})
			require.NoError(t, err, method)
		}
	})
}

func TestContractAuthPlatformOnlyEnforcement(t *testing.T) {
	fb := newContractTestFile("test/v1/platform_only.proto", "test.v1")
	fb.addMessage("EmptyReq")
	fb.addMessage("EmptyResp")
	fb.addService("PlatformContractService",
		&bladev1.ServiceOptions{
			LogicalService:     "system",
			DefaultRpcScope:    "blade.rpc.system.access",
			DefaultRpcIdentity: bladev1.RpcIdentity_USER,
			GatewayExposed:     true,
			BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
			DefaultHttpProfile: &bladev1.HttpProfile{
				TenantMode: bladev1.TenantMode_REQUIRED,
			},
		},
		contractTestMethod("MachinePlatformOp", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:     bladev1.AccessLevel_PUBLIC,
				TenantMode: bladev1.TenantMode_PLATFORM_ONLY,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_MACHINE,
				Callers:  []string{"gateway"},
			},
		}),
		contractTestMethod("UserPlatformOp", ".test.v1.EmptyReq", ".test.v1.EmptyResp", &bladev1.MethodOptions{
			Auth: &bladev1.AuthPolicy{
				Access:      bladev1.AccessLevel_PERMISSION,
				Permissions: []string{"tenant:add"},
				TenantMode:  bladev1.TenantMode_PLATFORM_ONLY,
			},
			Rpc: &bladev1.RpcPolicy{
				Identity: bladev1.RpcIdentity_USER,
				Callers:  []string{"gateway"},
			},
		}),
	)

	reg, err := contract.Load(fb.build(t))
	require.NoError(t, err)
	ic, err := NewContractAuthInterceptor(ContractAuthOptions{
		Registry: reg,
		Services: []string{"test.v1.PlatformContractService"},
	})
	require.NoError(t, err)

	okHandler := func(ctx context.Context, req any) (any, error) { return "ok", nil }

	t.Run("machine call enforces platform tenant", func(t *testing.T) {
		denyCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), metadata.Pairs(MetadataTenantID, "100001")), machineCallerKey{}, "gateway")
		_, err := ic(denyCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.PlatformContractService/MachinePlatformOp"}, okHandler)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		allowCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), metadata.Pairs(MetadataTenantID, "000000")), machineCallerKey{}, "gateway")
		_, err = ic(allowCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.PlatformContractService/MachinePlatformOp"}, okHandler)
		require.NoError(t, err)
	})

	t.Run("user call enforces platform tenant", func(t *testing.T) {
		denyCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), metadata.Pairs(MetadataTenantID, "100001", MetadataUserID, "1")), machineCallerKey{}, "gateway")
		_, err := ic(denyCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.PlatformContractService/UserPlatformOp"}, okHandler)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		allowCtx := context.WithValue(metadata.NewIncomingContext(t.Context(), metadata.Pairs(MetadataTenantID, "000000", MetadataUserID, "1")), machineCallerKey{}, "gateway")
		_, err = ic(allowCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test.v1.PlatformContractService/UserPlatformOp"}, okHandler)
		require.NoError(t, err)
	})
}
