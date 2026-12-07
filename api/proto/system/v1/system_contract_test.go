// Package systemv1_test 验证 SystemService 日志相关 Protobuf 契约注解、查询别名与权限边界。
package systemv1_test

import (
	"slices"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestSystemServiceLogContractAnnotations 验证三类日志列表、详情与上报 RPC 的 HTTP 路径、权限与查询别名契约。
func TestSystemServiceLogContractAnnotations(t *testing.T) {
	fd := systemv1.File_api_proto_system_v1_system_proto
	svcDesc := fd.Services().ByName("SystemService")
	if svcDesc == nil {
		t.Fatal("未找到 SystemService 服务描述")
	}

	type rpcSpec struct {
		httpMethod string
		path       string
		reqMode    bladev1.RequestMode
		respMode   bladev1.ResponseMode
		access     bladev1.AccessLevel
		perms      []string
		beforeHook bool
	}

	expected := map[string]rpcSpec{
		"ListAuditLogs": {
			httpMethod: "GET",
			path:       "/blade-system/log/api/list",
			reqMode:    bladev1.RequestMode_QUERY,
			respMode:   bladev1.ResponseMode_VO_ADAPTER,
			access:     bladev1.AccessLevel_PERMISSION,
			perms:      []string{"log:api:list"},
			beforeHook: true,
		},
		"GetAuditLog": {
			httpMethod: "GET",
			path:       "/blade-system/log/api/detail",
			reqMode:    bladev1.RequestMode_QUERY,
			respMode:   bladev1.ResponseMode_VO_ADAPTER,
			access:     bladev1.AccessLevel_PERMISSION,
			perms:      []string{"log:api:list"},
		},
		"ListErrorLogs": {
			httpMethod: "GET",
			path:       "/blade-system/log/error/list",
			reqMode:    bladev1.RequestMode_QUERY,
			respMode:   bladev1.ResponseMode_VO_ADAPTER,
			access:     bladev1.AccessLevel_PERMISSION,
			perms:      []string{"log:error:list"},
			beforeHook: true,
		},
		"GetErrorLog": {
			httpMethod: "GET",
			path:       "/blade-system/log/error/detail",
			reqMode:    bladev1.RequestMode_QUERY,
			respMode:   bladev1.ResponseMode_VO_ADAPTER,
			access:     bladev1.AccessLevel_PERMISSION,
			perms:      []string{"log:error:list"},
		},
		"ListUsualLogs": {
			httpMethod: "GET",
			path:       "/blade-system/log/usual/list",
			reqMode:    bladev1.RequestMode_QUERY,
			respMode:   bladev1.ResponseMode_VO_ADAPTER,
			access:     bladev1.AccessLevel_PERMISSION,
			perms:      []string{"log:usual:list"},
			beforeHook: true,
		},
		"GetUsualLog": {
			httpMethod: "GET",
			path:       "/blade-system/log/usual/detail",
			reqMode:    bladev1.RequestMode_QUERY,
			respMode:   bladev1.ResponseMode_VO_ADAPTER,
			access:     bladev1.AccessLevel_PERMISSION,
			perms:      []string{"log:usual:list"},
		},
	}

	for name, want := range expected {
		m := svcDesc.Methods().ByName(protoreflect.Name(name))
		if m == nil {
			t.Fatalf("未找到 RPC %s", name)
		}
		mOpts, ok := proto.GetExtension(m.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if !ok || mOpts == nil {
			t.Fatalf("RPC %s 缺少 blade.v1.method 扩展", name)
		}
		httpOpts := mOpts.GetHttp()
		authOpts := mOpts.GetAuth()
		if httpOpts == nil || authOpts == nil {
			t.Fatalf("RPC %s 缺少 http 或 auth 配置", name)
		}
		if httpOpts.GetMethod() != want.httpMethod ||
			httpOpts.GetPath() != want.path ||
			httpOpts.GetRequestMode() != want.reqMode ||
			httpOpts.GetResponseMode() != want.respMode ||
			httpOpts.GetBeforeInvokeHook() != want.beforeHook {
			t.Fatalf("RPC %s HTTP 契约不符: got=%+v want=%+v", name, httpOpts, want)
		}
		if authOpts.GetAccess() != want.access || !slices.Equal(authOpts.GetPermissions(), want.perms) {
			t.Fatalf("RPC %s 权限契约不符: got=%+v want=%+v", name, authOpts, want)
		}
	}

	assertAliases := func(msgName string, aliases map[string][]string) {
		t.Helper()
		md := fd.Messages().ByName(protoreflect.Name(msgName))
		if md == nil {
			t.Fatalf("未找到消息 %s", msgName)
		}
		for fieldName, wantAliases := range aliases {
			f := md.Fields().ByName(protoreflect.Name(fieldName))
			if f == nil {
				t.Fatalf("消息 %s 缺少字段 %s", msgName, fieldName)
			}
			fOpts, _ := proto.GetExtension(f.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
			if len(wantAliases) > 0 && (fOpts == nil || !slices.Equal(fOpts.GetQueryAliases(), wantAliases)) {
				t.Fatalf("消息 %s.%s query_aliases 不符: got=%v want=%v", msgName, fieldName, fOpts.GetQueryAliases(), wantAliases)
			}
		}
	}

	assertAliases("ListAuditLogsRequest", map[string][]string{
		"service_name": {"serviceName"},
		"status_code":  {"statusCode"},
		"trace_id":     {"traceId"},
		"start_time":   {"startTime"},
		"end_time":     {"endTime"},
	})
	assertAliases("ListErrorLogsRequest", map[string][]string{
		"service_name": {"serviceName"},
		"account":      nil,
		"status_code":  {"statusCode"},
		"error_type":   {"errorType"},
		"trace_id":     {"traceId"},
		"start_time":   {"startTime"},
		"end_time":     {"endTime"},
	})
	assertAliases("ListUsualLogsRequest", map[string][]string{
		"service_id":  {"serviceId"},
		"server_host": {"serverHost"},
		"log_level":   {"logLevel"},
		"log_id":      {"logId"},
		"request_uri": {"requestUri"},
		"start_time":  {"startTime"},
		"end_time":    {"endTime"},
	})

	for _, detailReq := range []string{"GetAuditLogRequest", "GetErrorLogRequest", "GetUsualLogRequest"} {
		md := fd.Messages().ByName(protoreflect.Name(detailReq))
		if md == nil {
			t.Fatalf("未找到详情请求消息 %s", detailReq)
		}
		idField := md.Fields().ByName("id")
		if idField == nil {
			t.Fatalf("消息 %s 缺少 id 字段", detailReq)
		}
		fOpts, _ := proto.GetExtension(idField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		if fOpts == nil || !fOpts.GetRequired() || !fOpts.GetIdString() {
			t.Fatalf("消息 %s.id 必须同时标注 required=true 与 id_string=true: %+v", detailReq, fOpts)
		}
	}
}
