package gengateway

import (
	"bytes"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestGenGatewayZeroAnnotationBaseline(t *testing.T) {
	files := []protoreflect.FileDescriptor{bladev1.File_api_proto_blade_v1_contract_proto}
	out, err := generateFromDescriptors(files, "")
	require.NoError(t, err)
	require.Empty(t, out)

	dir := t.TempDir()
	keepFile := filepath.Join(dir, "routes.go")
	require.NoError(t, os.WriteFile(keepFile, []byte("package handler\n"), 0o644))

	require.NoError(t, runGenGateway(false, true, dir, "", files))

	staleFile := filepath.Join(dir, "stale_contract_gen.go")
	require.NoError(t, os.WriteFile(staleFile, []byte("package handler\n"), 0o644))
	err = runGenGateway(false, true, dir, "", files)
	require.Error(t, err)
	require.Contains(t, err.Error(), "stale_contract_gen.go")

	require.NoError(t, runGenGateway(true, false, dir, "", files))
	_, statErr := os.Stat(staleFile)
	require.True(t, os.IsNotExist(statErr))
	_, keepErr := os.Stat(keepFile)
	require.NoError(t, keepErr)

	require.Error(t, runGenGateway(false, false, dir, "", files))
	require.Error(t, runGenGateway(true, true, dir, "", files))

	require.Error(t, runGenGateway(false, true, dir, "CommercePaymentService", files))
}

func TestGenGatewayFailClosedOnPartialAnnotation(t *testing.T) {
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("api/proto/bad/v1/bad.proto"),
		Package:    proto.String("bad.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"api/proto/blade/v1/contract.proto"},
		Options:    &descriptorpb.FileOptions{GoPackage: proto.String("github.com/go-blade/api/proto/bad/v1;badv1")},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("BadReq")},
			{Name: proto.String("BadResp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("BadService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("DoBad"),
						InputType:  proto.String(".bad.v1.BadReq"),
						OutputType: proto.String(".bad.v1.BadResp"),
						Options: func() *descriptorpb.MethodOptions {
							mo := &descriptorpb.MethodOptions{}
							proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
								Http: &bladev1.HttpBinding{Method: "GET", Path: "/bad", RequestMode: bladev1.RequestMode_QUERY},
								Auth: &bladev1.AuthPolicy{
									Access:     bladev1.AccessLevel_PUBLIC,
									TenantMode: bladev1.TenantMode_OPTIONAL,
								},
								Rpc: &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
							})
							return mo
						}(),
					},
				},
			},
		},
	}

	regFiles := new(protoregistry.Files)
	require.NoError(t, regFiles.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, regFiles.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	fd, err := protodesc.NewFile(fdp, regFiles)
	require.NoError(t, err)

	_, err = generateFromDescriptors([]protoreflect.FileDescriptor{fd}, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "lacks blade.v1.service")
}

func buildAnnotatedMultiServiceDescriptors(t *testing.T) []protoreflect.FileDescriptor {
	t.Helper()

	commerceFDP := protodesc.ToFileDescriptorProto(commercev1.File_api_proto_commerce_v1_commerce_proto)
	for _, sd := range commerceFDP.Service {
		if sd.GetName() == "CommerceService" {
			so := &descriptorpb.ServiceOptions{}
			proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
				LogicalService:     "commerce",
				DefaultRpcScope:    "blade.rpc.commerce.access",
				DefaultRpcIdentity: bladev1.RpcIdentity_USER,
				GatewayExposed:     true,
				BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
				DefaultHttpProfile: &bladev1.HttpProfile{
					JsonNaming:       bladev1.JsonNaming_SNAKE_CASE,
					NoStore:          true,
					OmitAuditPayload: true,
					MaxBodyBytes:     4 << 20,
					TenantMode:       bladev1.TenantMode_COMMERCE_FIXED,
					ErrorProfile:     bladev1.ErrorProfile_COMMERCE,
				},
			})
			sd.Options = so
			for _, md := range sd.Method {
				mo := &descriptorpb.MethodOptions{}
				switch md.GetName() {
				case "ListFulfillmentVersions":
					proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:       "GET",
							Path:         "/blade-commerce/fulfillment/versions",
							RequestMode:  bladev1.RequestMode_QUERY,
							ResponseMode: bladev1.ResponseMode_PROTO_JSON,
						},
						Auth: &bladev1.AuthPolicy{
							Access:      bladev1.AccessLevel_PERMISSION,
							Permissions: []string{commercev1.PermissionCatalogView},
						},
					})
				default:
					proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
						Rpc: &bladev1.RpcPolicy{
							Identity: bladev1.RpcIdentity_INHERIT,
							Callers:  []string{"desk"},
						},
					})
				}
				md.Options = mo
			}
		}
	}

	paymentFDP := protodesc.ToFileDescriptorProto(commercev1.File_api_proto_commerce_v1_payment_proto)
	for _, msg := range paymentFDP.MessageType {
		if msg.GetName() == "CheckoutRechargeRequest" {
			for _, f := range msg.Field {
				if f.GetName() == "client_ip" {
					if f.Options == nil {
						f.Options = &descriptorpb.FieldOptions{}
					}
					proto.SetExtension(f.Options, bladev1.E_Field, &bladev1.FieldOptions{ServerInjected: true})
				}
			}
		}
	}
	for _, sd := range paymentFDP.Service {
		if sd.GetName() == "CommercePaymentService" {
			so := &descriptorpb.ServiceOptions{}
			proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
				LogicalService:     "commerce",
				DefaultRpcScope:    "blade.rpc.commerce.access",
				DefaultRpcIdentity: bladev1.RpcIdentity_USER,
				GatewayExposed:     true,
				BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
				DefaultHttpProfile: &bladev1.HttpProfile{
					JsonNaming:       bladev1.JsonNaming_SNAKE_CASE,
					NoStore:          true,
					OmitAuditPayload: true,
					MaxBodyBytes:     128 << 10,
					TenantMode:       bladev1.TenantMode_COMMERCE_FIXED,
					ErrorProfile:     bladev1.ErrorProfile_PAYMENT,
				},
			})
			sd.Options = so
			for _, md := range sd.Method {
				mo := &descriptorpb.MethodOptions{}
				switch md.GetName() {
				case "GetPaymentSettings":
					proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:       "GET",
							Path:         "/blade-commerce/payment/settings",
							RequestMode:  bladev1.RequestMode_QUERY,
							ResponseMode: bladev1.ResponseMode_PROTO_JSON,
						},
						Auth: &bladev1.AuthPolicy{
							Access:          bladev1.AccessLevel_PERMISSION,
							Permissions:     []string{commercev1.PermissionPaymentSettingsView},
							ExactPermission: true,
						},
					})
				case "TestPaymentMerchant":
					proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:       "POST",
							Path:         "/blade-commerce/payment/merchant/test",
							RequestMode:  bladev1.RequestMode_JSON_STRICT,
							ResponseMode: bladev1.ResponseMode_VO_ADAPTER,
						},
						Auth: &bladev1.AuthPolicy{
							Access:          bladev1.AccessLevel_PERMISSION,
							Permissions:     []string{commercev1.PermissionPaymentSettingsEdit},
							ExactPermission: true,
						},
					})
				case "CheckoutRecharge":
					proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:         "POST",
							Path:           "/blade-commerce/me/recharge/checkout",
							RequestMode:    bladev1.RequestMode_JSON_STRICT,
							ResponseMode:   bladev1.ResponseMode_PROTO_JSON,
							IdempotentMode: bladev1.IdempotentMode_HEADER_KEY,
						},
						Auth: &bladev1.AuthPolicy{
							Access:      bladev1.AccessLevel_PERMISSION,
							Permissions: []string{commercev1.PermissionMyRecharge},
						},
					})
				case "NotifyPayment":
					proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
						Http: &bladev1.HttpBinding{
							Method:        "POST",
							Path:          "/blade-commerce/payment/notify/{channel}/{merchant_id}",
							CustomHandler: true,
							AdditionalBindings: []*bladev1.HttpBinding{
								{
									Method:        "GET",
									Path:          "/blade-commerce/payment/notify/{channel}/{merchant_id}",
									CustomHandler: true,
								},
							},
						},
						Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_PUBLIC},
						Rpc:  &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
					})
				default:
					proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
						Rpc: &bladev1.RpcPolicy{
							Identity: bladev1.RpcIdentity_INHERIT,
							Callers:  []string{"desk"},
						},
					})
				}
				md.Options = mo
			}
		}
	}

	fulfillmentFDP := protodesc.ToFileDescriptorProto(fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto)
	for _, sd := range fulfillmentFDP.Service {
		if sd.GetName() == "FulfillmentService" {
			so := &descriptorpb.ServiceOptions{}
			proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
				LogicalService:     "vpn",
				DefaultRpcScope:    "blade.rpc.vpn.fulfillment",
				DefaultRpcIdentity: bladev1.RpcIdentity_MACHINE,
				GatewayExposed:     false,
				BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
			})
			sd.Options = so
			for _, md := range sd.Method {
				mo := &descriptorpb.MethodOptions{}
				proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
					Rpc: &bladev1.RpcPolicy{
						Identity: bladev1.RpcIdentity_INHERIT,
						Callers:  []string{"commerce"},
					},
				})
				md.Options = mo
			}
		}
	}

	regFiles := new(protoregistry.Files)
	require.NoError(t, regFiles.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, regFiles.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	require.NoError(t, regFiles.RegisterFile(systemv1.File_api_proto_system_v1_system_proto))

	fulfillmentFD, err := protodesc.NewFile(fulfillmentFDP, regFiles)
	require.NoError(t, err)
	require.NoError(t, regFiles.RegisterFile(fulfillmentFD))

	commerceFD, err := protodesc.NewFile(commerceFDP, regFiles)
	require.NoError(t, err)
	require.NoError(t, regFiles.RegisterFile(commerceFD))

	paymentFD, err := protodesc.NewFile(paymentFDP, regFiles)
	require.NoError(t, err)

	return []protoreflect.FileDescriptor{fulfillmentFD, commerceFD, paymentFD}
}

func TestGenGatewayMultiServiceCodegenAndDriftGate(t *testing.T) {
	files := buildAnnotatedMultiServiceDescriptors(t)

	generated, err := generateFromDescriptors(files, "")
	require.NoError(t, err)

	require.Len(t, generated, 2)
	require.Contains(t, generated, "commerce_contract_gen.go")
	require.Contains(t, generated, "commerce_payment_contract_gen.go")

	commerceSrc := string(generated["commerce_contract_gen.go"])
	formattedCommerce, err := format.Source(generated["commerce_contract_gen.go"])
	require.NoError(t, err)
	require.Equal(t, formattedCommerce, generated["commerce_contract_gen.go"])
	require.Contains(t, commerceSrc, `fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"`)
	require.Contains(t, commerceSrc, "type CommerceServiceHooks struct{}")
	require.Contains(t, commerceSrc, "func registerCommerceServiceContractRoutes(")
	require.Contains(t, commerceSrc, "return clientFn().ListFulfillmentVersions(ctx, req, opts...)")

	payBytes := generated["commerce_payment_contract_gen.go"]
	formattedPay, err := format.Source(payBytes)
	require.NoError(t, err)
	require.Equal(t, formattedPay, payBytes)

	fset := token.NewFileSet()
	astFile, err := parser.ParseFile(fset, "commerce_payment_contract_gen.go", payBytes, parser.ParseComments)
	require.NoError(t, err)

	var hookFields []string
	for _, decl := range astFile.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gd.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok || ts.Name.Name != "CommercePaymentServiceHooks" {
				continue
			}
			st, ok := ts.Type.(*ast.StructType)
			require.True(t, ok)
			for _, f := range st.Fields.List {
				for _, name := range f.Names {
					hookFields = append(hookFields, name.Name)
				}
			}
		}
	}
	require.ElementsMatch(t, []string{
		"CheckoutRechargeBeforeInvoke",
		"NotifyPayment",
		"TestPaymentMerchantToVO",
	}, hookFields)

	paySrc := string(payBytes)
	require.Contains(t, paySrc, "gateway.RestPath(route")
	require.Contains(t, paySrc, "gateway.RouteOptions(route")
	require.Contains(t, paySrc, "return clientFn().GetPaymentSettings(ctx, req, opts...)")
	require.Contains(t, paySrc, "hooks.NotifyPayment == nil")
	require.Contains(t, paySrc, "hooks.CheckoutRechargeBeforeInvoke == nil")
	require.Contains(t, paySrc, "hooks.TestPaymentMerchantToVO == nil")

	outDir := t.TempDir()
	require.NoError(t, runGenGateway(true, false, outDir, "", files))
	require.NoError(t, runGenGateway(false, true, outDir, "", files))

	payPath := filepath.Join(outDir, "commerce_payment_contract_gen.go")
	orig, err := os.ReadFile(payPath)
	require.NoError(t, err)

	tampered := bytes.Replace(orig, []byte("DO NOT EDIT."), []byte("DO NOT ED1T."), 1)
	require.NoError(t, os.WriteFile(payPath, tampered, 0o644))
	err = runGenGateway(false, true, outDir, "", files)
	require.Error(t, err)
	require.Contains(t, err.Error(), "漂移")

	require.NoError(t, os.WriteFile(payPath, orig, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(outDir, "orphan_contract_gen.go"), []byte("package handler\n"), 0o644))
	err = runGenGateway(false, true, outDir, "", files)
	require.Error(t, err)
	require.Contains(t, err.Error(), "orphan_contract_gen.go")

	require.NoError(t, os.Remove(filepath.Join(outDir, "orphan_contract_gen.go")))
	require.NoError(t, os.Remove(payPath))
	err = runGenGateway(false, true, outDir, "", files)
	require.Error(t, err)
	require.Contains(t, err.Error(), "缺失生成文件")

	require.NoError(t, runGenGateway(true, false, outDir, "", files))
	require.NoError(t, runGenGateway(false, true, outDir, "CommercePaymentService", files))
	require.Error(t, runGenGateway(false, true, outDir, "UnknownService", files))
	require.False(t, strings.Contains(commerceSrc, "TestPaymentMerchant"))
}

func TestGenGatewayNestedServerInjectedCycleSafe(t *testing.T) {
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("api/proto/nested/v1/nested.proto"),
		Package:    proto.String("nested.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"api/proto/blade/v1/contract.proto"},
		Options:    &descriptorpb.FileOptions{GoPackage: proto.String("github.com/go-blade/api/proto/nested/v1;nestedv1")},
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("InnerCtx"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:     proto.String("self"),
						Number:   proto.Int32(1),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".nested.v1.InnerCtx"),
					},
					{
						Name:   proto.String("operator_ip"),
						Number: proto.Int32(2),
						Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
						Options: func() *descriptorpb.FieldOptions {
							fo := &descriptorpb.FieldOptions{}
							proto.SetExtension(fo, bladev1.E_Field, &bladev1.FieldOptions{ServerInjected: true})
							return fo
						}(),
					},
				},
			},
			{
				Name: proto.String("OuterReq"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:     proto.String("ctx"),
						Number:   proto.Int32(1),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".nested.v1.InnerCtx"),
					},
				},
			},
			{Name: proto.String("OuterResp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("NestedService"),
				Options: func() *descriptorpb.ServiceOptions {
					so := &descriptorpb.ServiceOptions{}
					proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
						LogicalService:     "nested",
						DefaultRpcScope:    "blade.rpc.nested.access",
						DefaultRpcIdentity: bladev1.RpcIdentity_USER,
						GatewayExposed:     true,
						BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
						DefaultHttpProfile: &bladev1.HttpProfile{
							TenantMode: bladev1.TenantMode_REQUIRED,
						},
					})
					return so
				}(),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("Apply"),
						InputType:  proto.String(".nested.v1.OuterReq"),
						OutputType: proto.String(".nested.v1.OuterResp"),
						Options: func() *descriptorpb.MethodOptions {
							mo := &descriptorpb.MethodOptions{}
							proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
								Http: &bladev1.HttpBinding{
									Method:      "POST",
									Path:        "/blade-nested/apply",
									RequestMode: bladev1.RequestMode_JSON_STRICT,
								},
								Auth: &bladev1.AuthPolicy{Access: bladev1.AccessLevel_AUTHENTICATED},
							})
							return mo
						}(),
					},
				},
			},
		},
	}

	regFiles := new(protoregistry.Files)
	require.NoError(t, regFiles.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, regFiles.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	fd, err := protodesc.NewFile(fdp, regFiles)
	require.NoError(t, err)

	out, err := generateFromDescriptors([]protoreflect.FileDescriptor{fd}, "")
	require.NoError(t, err)
	src := string(out["nested_contract_gen.go"])
	require.Contains(t, src, "ApplyBeforeInvoke func(context.Context, *http.Request, *nestedv1.OuterReq) error")
	require.Contains(t, src, "BeforeInvoke: hooks.ApplyBeforeInvoke")
}

func TestGenGatewayCustomHandlerCrossPackageNoUnusedImport(t *testing.T) {
	otherFDP := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("api/proto/other/v1/other.proto"),
		Package: proto.String("other.v1"),
		Syntax:  proto.String("proto3"),
		Options: &descriptorpb.FileOptions{GoPackage: proto.String("github.com/go-blade/api/proto/other/v1;otherv1")},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("CrossReq")},
			{Name: proto.String("CrossResp")},
		},
	}

	customFDP := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("api/proto/customsvc/v1/custom.proto"),
		Package:    proto.String("customsvc.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"api/proto/blade/v1/contract.proto", "api/proto/other/v1/other.proto"},
		Options:    &descriptorpb.FileOptions{GoPackage: proto.String("github.com/go-blade/api/proto/customsvc/v1;customsvcv1")},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("LocalReq")},
			{Name: proto.String("LocalResp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("CustomOnlyService"),
				Options: func() *descriptorpb.ServiceOptions {
					so := &descriptorpb.ServiceOptions{}
					proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
						LogicalService:     "customsvc",
						DefaultRpcScope:    "blade.rpc.customsvc.access",
						DefaultRpcIdentity: bladev1.RpcIdentity_USER,
						GatewayExposed:     true,
						BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
						DefaultHttpProfile: &bladev1.HttpProfile{
							TenantMode: bladev1.TenantMode_REQUIRED,
						},
					})
					return so
				}(),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("StreamCrossPkg"),
						InputType:  proto.String(".other.v1.CrossReq"),
						OutputType: proto.String(".other.v1.CrossResp"),
						Options: func() *descriptorpb.MethodOptions {
							mo := &descriptorpb.MethodOptions{}
							proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
								Http: &bladev1.HttpBinding{
									Method:        "GET",
									Path:          "/blade-custom/stream",
									CustomHandler: true,
								},
								Auth: &bladev1.AuthPolicy{
									Access:     bladev1.AccessLevel_PUBLIC,
									TenantMode: bladev1.TenantMode_OPTIONAL,
								},
								Rpc: &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
							})
							return mo
						}(),
					},
					{
						Name:       proto.String("PingLocal"),
						InputType:  proto.String(".customsvc.v1.LocalReq"),
						OutputType: proto.String(".customsvc.v1.LocalResp"),
						Options: func() *descriptorpb.MethodOptions {
							mo := &descriptorpb.MethodOptions{}
							proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
								Http: &bladev1.HttpBinding{
									Method:      "GET",
									Path:        "/blade-custom/ping",
									RequestMode: bladev1.RequestMode_QUERY,
								},
								Auth: &bladev1.AuthPolicy{
									Access:     bladev1.AccessLevel_PUBLIC,
									TenantMode: bladev1.TenantMode_OPTIONAL,
								},
								Rpc: &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
							})
							return mo
						}(),
					},
				},
			},
		},
	}

	regFiles := new(protoregistry.Files)
	require.NoError(t, regFiles.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, regFiles.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	otherFD, err := protodesc.NewFile(otherFDP, regFiles)
	require.NoError(t, err)
	require.NoError(t, regFiles.RegisterFile(otherFD))
	customFD, err := protodesc.NewFile(customFDP, regFiles)
	require.NoError(t, err)

	out, err := generateFromDescriptors([]protoreflect.FileDescriptor{otherFD, customFD}, "")
	require.NoError(t, err)
	require.Contains(t, out, "custom_only_contract_gen.go")

	genBytes := out["custom_only_contract_gen.go"]
	fset := token.NewFileSet()
	astFile, err := parser.ParseFile(fset, "custom_only_contract_gen.go", genBytes, parser.ImportsOnly)
	require.NoError(t, err)

	imports := make([]string, 0, len(astFile.Imports))
	for _, imp := range astFile.Imports {
		imports = append(imports, strings.Trim(imp.Path.Value, `"`))
	}
	require.Contains(t, imports, "github.com/go-blade/api/proto/customsvc/v1")
	require.NotContains(t, imports, "github.com/go-blade/api/proto/other/v1")
}

func TestGenerate_BeforeInvokeHookWithoutServerInjected(t *testing.T) {
	customFDP := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("api/proto/hooksvc/v1/hooksvc.proto"),
		Package: proto.String("hooksvc.v1"),
		Syntax:  proto.String("proto3"),
		Options: &descriptorpb.FileOptions{
			GoPackage: proto.String("github.com/go-blade/api/proto/hooksvc/v1;hooksvcv1"),
		},
		Dependency: []string{"api/proto/blade/v1/contract.proto"},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("HookReq")},
			{Name: proto.String("HookResp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("HookService"),
				Options: func() *descriptorpb.ServiceOptions {
					so := &descriptorpb.ServiceOptions{}
					proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
						LogicalService:     "hooksvc",
						DefaultRpcScope:    "blade.rpc.hooksvc.access",
						DefaultRpcIdentity: bladev1.RpcIdentity_MACHINE,
						GatewayExposed:     true,
						BackendAuthMode:    bladev1.BackendAuthMode_GATEWAY_DELEGATED,
					})
					return so
				}(),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("Run"),
						InputType:  proto.String(".hooksvc.v1.HookReq"),
						OutputType: proto.String(".hooksvc.v1.HookResp"),
						Options: func() *descriptorpb.MethodOptions {
							mo := &descriptorpb.MethodOptions{}
							proto.SetExtension(mo, bladev1.E_Method, &bladev1.MethodOptions{
								Http: &bladev1.HttpBinding{
									Method:           "GET",
									Path:             "/blade-hook/run",
									RequestMode:      bladev1.RequestMode_QUERY,
									BeforeInvokeHook: true,
								},
								Auth: &bladev1.AuthPolicy{
									Access:     bladev1.AccessLevel_PUBLIC,
									TenantMode: bladev1.TenantMode_OPTIONAL,
								},
								Rpc: &bladev1.RpcPolicy{Identity: bladev1.RpcIdentity_MACHINE},
							})
							return mo
						}(),
					},
				},
			},
		},
	}

	regFiles := new(protoregistry.Files)
	require.NoError(t, regFiles.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	hookFD, err := protodesc.NewFile(customFDP, regFiles)
	require.NoError(t, err)

	out, err := generateFromDescriptors([]protoreflect.FileDescriptor{hookFD}, "")
	require.NoError(t, err)
	code := string(out["hook_contract_gen.go"])
	require.Contains(t, code, "RunBeforeInvoke func(")
	require.Contains(t, code, "if hooks.RunBeforeInvoke == nil")
	require.Contains(t, code, "BeforeInvoke: hooks.RunBeforeInvoke")
}
