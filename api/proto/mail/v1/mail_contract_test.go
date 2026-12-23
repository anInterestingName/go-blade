// Package mailv1_test 验证 MailService Protobuf 契约扩展注解、权限与凭据只写安全边界。
package mailv1_test

import (
	"slices"
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestMailServiceContractAnnotations 验证 MailService 17 个 RPC 的治理选项、精确权限、内部机器边界与字段安全契约。
func TestMailServiceContractAnnotations(t *testing.T) {
	fd := mailv1.File_api_proto_mail_v1_mail_proto
	svcDesc := fd.Services().ByName("MailService")
	if svcDesc == nil {
		t.Fatal("未找到 MailService 服务描述")
	}

	svcOpts, ok := proto.GetExtension(svcDesc.Options(), bladev1.E_Service).(*bladev1.ServiceOptions)
	if !ok || svcOpts == nil {
		t.Fatal("MailService 缺少 blade.v1.service 契约选项")
	}
	if svcOpts.GetLogicalService() != "system" ||
		svcOpts.GetDefaultRpcScope() != "blade.rpc.system.mail-admin" ||
		svcOpts.GetDefaultRpcIdentity() != bladev1.RpcIdentity_USER ||
		!svcOpts.GetGatewayExposed() ||
		svcOpts.GetBackendAuthMode() != bladev1.BackendAuthMode_GATEWAY_DELEGATED {
		t.Fatalf("MailService 服务级契约选项不符合预期: %+v", svcOpts)
	}
	prof := svcOpts.GetDefaultHttpProfile()
	if prof == nil ||
		prof.GetJsonNaming() != bladev1.JsonNaming_CAMEL_CASE ||
		!prof.GetNoStore() ||
		!prof.GetOmitAuditPayload() ||
		prof.GetMaxBodyBytes() != 1048576 ||
		prof.GetTenantMode() != bladev1.TenantMode_REQUIRED ||
		prof.GetErrorProfile() != bladev1.ErrorProfile_STANDARD {
		t.Fatalf("MailService 默认 HTTP 治理配置不符合预期: %+v", prof)
	}

	methods := svcDesc.Methods()
	if methods.Len() != 17 {
		t.Fatalf("MailService RPC 数量异常: got %d want 17", methods.Len())
	}

	type httpRPCSpec struct {
		httpMethod string
		path       string
		perm       string
		reqMode    bladev1.RequestMode
		idempotent bladev1.IdempotentMode
		rateLimit  string
		auditField string
	}
	expectedHTTP := map[string]httpRPCSpec{
		"GetMailOverview":       {"GET", "/blade-system/mail/overview", "system:mail:view", bladev1.RequestMode_QUERY, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", ""},
		"UpdateMailPolicy":      {"POST", "/blade-system/mail/policy/save", "system:mail:channel:edit", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", ""},
		"ListMailChannels":      {"GET", "/blade-system/mail/channels/list", "system:mail:view", bladev1.RequestMode_QUERY, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", ""},
		"SaveMailChannel":       {"POST", "/blade-system/mail/channel/save", "system:mail:channel:edit", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", "id"},
		"ActivateMailChannel":   {"POST", "/blade-system/mail/channel/activate", "system:mail:channel:edit", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", "id"},
		"DeactivateMailChannel": {"POST", "/blade-system/mail/channel/deactivate", "system:mail:channel:edit", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", "id"},
		"DeleteMailChannel":     {"POST", "/blade-system/mail/channel/delete", "system:mail:channel:edit", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", "id"},
		"DiagnoseMailChannel":   {"POST", "/blade-system/mail/channel/diagnose", "system:mail:test", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_BYPASS_REPLAY, "mail-diagnose", "channel_id"},
		"GetMailBrandProfile":   {"GET", "/blade-system/mail/brand/detail", "system:mail:view", bladev1.RequestMode_QUERY, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", ""},
		"SaveMailBrandProfile":  {"POST", "/blade-system/mail/brand/save", "system:mail:channel:edit", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", ""},
		"ListMailTemplates":     {"GET", "/blade-system/mail/templates/list", "system:mail:view", bladev1.RequestMode_QUERY, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", ""},
		"SaveMailTemplate":      {"POST", "/blade-system/mail/template/save", "system:mail:template:edit", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", "scene_code"},
		"PreviewMailTemplate":   {"POST", "/blade-system/mail/template/preview", "system:mail:view", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_BYPASS_REPLAY, "", "scene_code"},
		"ResetMailTemplate":     {"POST", "/blade-system/mail/template/reset", "system:mail:template:edit", bladev1.RequestMode_JSON_STRICT, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", "scene_code"},
		"ListMailDeliveryLogs":  {"GET", "/blade-system/mail/logs/list", "system:mail:log:view", bladev1.RequestMode_QUERY, bladev1.IdempotentMode_IDEMPOTENT_MODE_UNSPECIFIED, "", ""},
	}
	expectedInternal := map[string]bool{
		"SendMail":         true,
		"GetRuntimeStatus": true,
	}

	seenHTTP := make(map[string]string, len(expectedHTTP))
	for i := 0; i < methods.Len(); i++ {
		m := methods.Get(i)
		name := string(m.Name())
		mOpts, ok := proto.GetExtension(m.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		if !ok || mOpts == nil {
			t.Fatalf("RPC %s 缺少 blade.v1.method 选项", name)
		}

		if expectedInternal[name] {
			if mOpts.GetHttp() != nil {
				t.Fatalf("内部机器 RPC %s 不得声明 HTTP 路由", name)
			}
			rpcOpts := mOpts.GetRpc()
			wantCallers := []string{"auth"}
			if name == "SendMail" {
				wantCallers = []string{"auth", "desk"}
			}
			if rpcOpts == nil ||
				rpcOpts.GetIdentity() != bladev1.RpcIdentity_MACHINE ||
				!slices.Equal(rpcOpts.GetCallers(), wantCallers) ||
				rpcOpts.GetScope() != "blade.rpc.system.mail-dispatch" {
				t.Fatalf("内部机器 RPC %s 策略不符合预期: %+v", name, rpcOpts)
			}
			if name == "GetRuntimeStatus" && (rpcOpts.Retryable == nil || !rpcOpts.GetRetryable()) {
				t.Fatalf("GetRuntimeStatus 应显式标注 retryable=true")
			}
			continue
		}

		want, ok := expectedHTTP[name]
		if !ok {
			t.Fatalf("未登记预期的 MailService RPC: %s", name)
		}
		httpOpts := mOpts.GetHttp()
		authOpts := mOpts.GetAuth()
		if httpOpts == nil || authOpts == nil {
			t.Fatalf("管理端 RPC %s 缺少 http 或 auth 选项", name)
		}
		key := httpOpts.GetMethod() + " " + httpOpts.GetPath()
		if prev, dup := seenHTTP[key]; dup {
			t.Fatalf("重复 HTTP 路由 %s: %s 与 %s", key, prev, name)
		}
		seenHTTP[key] = name

		if httpOpts.GetMethod() != want.httpMethod ||
			httpOpts.GetPath() != want.path ||
			httpOpts.GetRequestMode() != want.reqMode ||
			httpOpts.GetResponseMode() != bladev1.ResponseMode_PROTO_JSON ||
			httpOpts.GetCustomHandler() ||
			httpOpts.GetIdempotentMode() != want.idempotent ||
			httpOpts.GetRateLimitGroup() != want.rateLimit ||
			httpOpts.GetAuditObjectField() != want.auditField {
			t.Fatalf("RPC %s HTTP 契约不符合预期: got %+v want %+v", name, httpOpts, want)
		}
		if authOpts.GetAccess() != bladev1.AccessLevel_PERMISSION ||
			!slices.Equal(authOpts.GetPermissions(), []string{want.perm}) ||
			!authOpts.GetExactPermission() {
			t.Fatalf("RPC %s 权限契约不符合预期: got %+v want %s (exact=true)", name, authOpts, want.perm)
		}
		if name == "SaveMailChannel" {
			if httpOpts.NoStore == nil || !httpOpts.GetNoStore() ||
				httpOpts.OmitAuditPayload == nil || !httpOpts.GetOmitAuditPayload() {
				t.Fatalf("SaveMailChannel 必须显式标注 no_store=true 与 omit_audit_payload=true")
			}
		}
		if name == "DiagnoseMailChannel" {
			if mOpts.GetRpc() == nil || mOpts.GetRpc().GetTimeoutMs() != 30000 {
				t.Fatalf("DiagnoseMailChannel 应设置 timeout_ms=30000: got %+v", mOpts.GetRpc())
			}
		}
	}

	// 验证 SaveMailChannelRequest.secret 必须标注 write_only=true。
	saveChanReq := fd.Messages().ByName("SaveMailChannelRequest")
	if saveChanReq == nil {
		t.Fatal("未找到 SaveMailChannelRequest")
	}
	secretField := saveChanReq.Fields().ByName(protoreflect.Name("secret"))
	if secretField == nil {
		t.Fatal("SaveMailChannelRequest 缺少 secret 字段")
	}
	secretOpts, _ := proto.GetExtension(secretField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
	if secretOpts == nil || !secretOpts.GetWriteOnly() {
		t.Fatal("SaveMailChannelRequest.secret 必须标注 write_only=true")
	}

	// 验证所有响应消息均不包含 write_only 字段或明文凭据字段名。
	forbiddenRespNames := []string{"secret", "password", "api_key", "ciphertext"}
	for i := 0; i < methods.Len(); i++ {
		m := methods.Get(i)
		assertNoSecretLeakInMessage(t, m.Output(), forbiddenRespNames, make(map[protoreflect.FullName]bool))
	}
}

func assertNoSecretLeakInMessage(
	t *testing.T,
	msg protoreflect.MessageDescriptor,
	forbidden []string,
	visited map[protoreflect.FullName]bool,
) {
	t.Helper()
	if msg == nil || visited[msg.FullName()] {
		return
	}
	visited[msg.FullName()] = true
	fields := msg.Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		fOpts, _ := proto.GetExtension(f.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		if fOpts != nil && fOpts.GetWriteOnly() {
			t.Fatalf("响应消息 %s 不允许包含 write_only 字段 %s", msg.FullName(), f.Name())
		}
		lowerName := strings.ToLower(string(f.Name()))
		for _, bad := range forbidden {
			if lowerName == bad {
				t.Fatalf("响应消息 %s 不允许包含敏感凭据字段 %s", msg.FullName(), f.Name())
			}
		}
		if f.Kind() == protoreflect.MessageKind && !f.IsMap() {
			assertNoSecretLeakInMessage(t, f.Message(), forbidden, visited)
		}
	}
}
