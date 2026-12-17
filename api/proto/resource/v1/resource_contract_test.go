// Package resourcev1_test 验证 ResourceService Protobuf 契约扩展注解的完整性。
package resourcev1_test

import (
	"slices"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestResourceServiceContractAnnotations(t *testing.T) {
	svcDesc := resourcev1.File_api_proto_resource_v1_resource_proto.Services().ByName("ResourceService")
	if svcDesc == nil {
		t.Fatal("未找到 ResourceService 服务描述")
	}

	svcOpts, ok := proto.GetExtension(svcDesc.Options(), bladev1.E_Service).(*bladev1.ServiceOptions)
	if !ok || svcOpts == nil {
		t.Fatal("ResourceService 缺少 blade.v1.service 契约选项")
	}
	if svcOpts.GetLogicalService() != "resource" ||
		svcOpts.GetDefaultRpcScope() != "blade.rpc.resource.access" ||
		svcOpts.GetDefaultRpcIdentity() != bladev1.RpcIdentity_USER ||
		!svcOpts.GetGatewayExposed() ||
		svcOpts.GetBackendAuthMode() != bladev1.BackendAuthMode_GATEWAY_DELEGATED {
		t.Fatalf("ResourceService 服务级契约选项不符合预期: %+v", svcOpts)
	}
	prof := svcOpts.GetDefaultHttpProfile()
	if prof == nil ||
		prof.GetJsonNaming() != bladev1.JsonNaming_SNAKE_CASE ||
		prof.GetNoStore() ||
		prof.GetOmitAuditPayload() ||
		prof.GetMaxBodyBytes() != 4194304 ||
		prof.GetTenantMode() != bladev1.TenantMode_REQUIRED ||
		prof.GetErrorProfile() != bladev1.ErrorProfile_STANDARD {
		t.Fatalf("ResourceService 默认 HTTP 治理配置不符合预期: %+v", prof)
	}

	methods := svcDesc.Methods()
	if methods.Len() != 19 {
		t.Fatalf("ResourceService RPC 数量异常: got %d want 19", methods.Len())
	}

	commerceInternal := map[string]bool{
		"RegisterCommerceAsset": true,
		"SignCommerceAsset":     true,
		"ValidateCommerceCover": true,
	}

	seenHTTP := make(map[string]string)
	for i := 0; i < methods.Len(); i++ {
		m := methods.Get(i)
		name := string(m.Name())
		mOpts, ok := proto.GetExtension(m.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if !ok || mOpts == nil {
			t.Fatalf("RPC %s 缺少 blade.v1.method 选项", name)
		}

		if commerceInternal[name] {
			if mOpts.GetHttp() != nil {
				t.Fatalf("商城内部 RPC %s 不得声明 HTTP 路由", name)
			}
			rpcOpts := mOpts.GetRpc()
			if rpcOpts == nil ||
				!slices.Equal(rpcOpts.GetCallers(), []string{"commerce"}) ||
				rpcOpts.GetIdentity() != bladev1.RpcIdentity_USER ||
				rpcOpts.GetScope() != "blade.rpc.resource.commerce-assets" {
				t.Fatalf("商城内部 RPC %s 的 rpc 契约不符合预期: %+v", name, rpcOpts)
			}
			continue
		}

		httpOpts := mOpts.GetHttp()
		authOpts := mOpts.GetAuth()
		if httpOpts == nil || authOpts == nil {
			t.Fatalf("对外 RPC %s 缺少 http 或 auth 选项", name)
		}
		key := httpOpts.GetMethod() + " " + httpOpts.GetPath()
		if prev, dup := seenHTTP[key]; dup {
			t.Fatalf("重复 HTTP 路由 %s: %s 与 %s", key, prev, name)
		}
		seenHTTP[key] = name
	}

	// 验证已下线的旧代理/封面直传 RPC 不再存在于契约中。
	for _, removed := range []string{"PutFile", "GetFile", "PutCommerceCover", "GetCommerceCover"} {
		if methods.ByName(protoreflect.Name(removed)) != nil {
			t.Fatalf("已下线 RPC %s 不应仍存在于 ResourceService 契约中", removed)
		}
	}
	initResp := resourcev1.File_api_proto_resource_v1_resource_proto.Messages().ByName("InitDirectUploadResponse")
	if initResp == nil {
		t.Fatal("未找到 InitDirectUploadResponse")
	}
	if initResp.Fields().ByName(protoreflect.Name("proxy_url")) != nil {
		t.Fatal("InitDirectUploadResponse 不应再包含已下线字段 proxy_url")
	}

	// 验证脱敏与只写字段标注。
	ossInfo := resourcev1.File_api_proto_resource_v1_resource_proto.Messages().ByName("OssConfigInfo")
	if ossInfo == nil {
		t.Fatal("未找到 OssConfigInfo")
	}
	secField := ossInfo.Fields().ByName(protoreflect.Name("secret_key"))
	secOpts, _ := proto.GetExtension(secField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
	if secOpts == nil || secOpts.GetMask() != "secret" {
		t.Fatalf("OssConfigInfo.secret_key 必须声明 mask=\"secret\"")
	}

	saveOssReq := resourcev1.File_api_proto_resource_v1_resource_proto.Messages().ByName("SaveOssConfigRequest")
	if saveOssReq == nil {
		t.Fatal("未找到 SaveOssConfigRequest")
	}
	saveSecField := saveOssReq.Fields().ByName(protoreflect.Name("secret_key"))
	saveSecOpts, _ := proto.GetExtension(saveSecField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
	if saveSecOpts == nil || !saveSecOpts.GetWriteOnly() {
		t.Fatalf("SaveOssConfigRequest.secret_key 必须声明 write_only=true")
	}
}
