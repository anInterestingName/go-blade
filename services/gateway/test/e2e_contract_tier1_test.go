//go:build e2e_contract

// Package test 提供契约驱动网关与统一 RPC 策略底座的 Tier 1 全特性覆盖端到端测试。
package test

import (
	"bytes"
	"context"
	"fmt"
	"go/ast"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/api/openapi"
	bladev1 "github.com/go-blade/api/proto/blade/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"gopkg.in/yaml.v3"
)

// TestE2EContractTier1_FeatureCoverage 覆盖全部 11 项核心特性的正交核心契约与交付验收（>=55 用例）。
func TestE2EContractTier1_FeatureCoverage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	repoRoot := e2eContractRepoRoot(t)

	// -------------------------------------------------------------------------
	// F01: Issue 09–10 Triage (R1)
	// -------------------------------------------------------------------------
	t.Run("F01_Issue09_TriagedAndDetailsEdgeCases", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(repoRoot, ".scratch", "proto-contract-gateway-foundation", "issues", "09-system-and-auth-migration.md"))
		require.NoError(t, err)
		text := string(raw)
		require.NotContains(t, text, "Status: needs-triage", "工单 09 不得停留在 needs-triage 状态")
		require.Regexp(t, `Status:\s*(ready-for-agent|resolved)`, text)
		for _, keyword := range []string{"user/export", "user/import", "session/csrf", "VO_ADAPTER"} {
			assert.Contains(t, text, keyword, "工单 09 评估后应显式覆盖边界项: %s", keyword)
		}
	})

	t.Run("F01_Issue10_TriagedAndDetailsClosures", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(repoRoot, ".scratch", "proto-contract-gateway-foundation", "issues", "10-adr-docs-and-ci-closure.md"))
		require.NoError(t, err)
		text := string(raw)
		require.NotContains(t, text, "Status: needs-triage", "工单 10 不得停留在 needs-triage 状态")
		require.Regexp(t, `Status:\s*(ready-for-agent|resolved)`, text)
		for _, keyword := range []string{"0005-proto-contract-driven-gateway-and-rpc-policy.md", "GLOSSARY.md", "service-foundation-contract.md", "rpc-oauth2.md", "AGENTS.md", "check.ps1"} {
			assert.Contains(t, text, keyword)
		}
	})

	t.Run("F01_SpecStatusMatchesIssueFrontmatter", func(t *testing.T) {
		specRaw, err := os.ReadFile(filepath.Join(repoRoot, ".scratch", "proto-contract-gateway-foundation", "spec.md"))
		require.NoError(t, err)
		specText := string(specRaw)
		issuesDir := filepath.Join(repoRoot, ".scratch", "proto-contract-gateway-foundation", "issues")
		entries, err := os.ReadDir(issuesDir)
		require.NoError(t, err)
		statusRe := regexp.MustCompile(`(?m)^Status:\s*([a-z-]+)`)
		var count int
		for _, ent := range entries {
			if !strings.HasSuffix(ent.Name(), ".md") {
				continue
			}
			count++
			b, readErr := os.ReadFile(filepath.Join(issuesDir, ent.Name()))
			require.NoError(t, readErr)
			m := statusRe.FindStringSubmatch(string(b))
			require.Len(t, m, 2, "工单 %s 缺少 Status 字段", ent.Name())
			require.Equal(t, "resolved", m[1], "收官验收时工单 %s 应处于 resolved 状态", ent.Name())
			var matchedLine string
			for _, line := range strings.Split(specText, "\n") {
				if strings.Contains(line, ent.Name()+")") {
					matchedLine = strings.TrimSpace(line)
					break
				}
			}
			require.NotEmpty(t, matchedLine, "spec.md 状态表应登记工单 %s", ent.Name())
			cols := strings.Split(strings.Trim(matchedLine, "|"), "|")
			require.NotEmpty(t, cols, "spec.md 工单 %s 表格行格式非法: %s", ent.Name(), matchedLine)
			lastCol := strings.TrimSpace(cols[len(cols)-1])
			require.Equal(t, m[1], lastCol, "spec.md 中工单 %s 所在行状态应为 %s，实际行: %s", ent.Name(), m[1], matchedLine)
		}
		require.Equal(t, 10, count)
	})

	t.Run("F01_DependencyChainMatchesSpec", func(t *testing.T) {
		expectedDeps := map[string]string{
			"01-": "none",
			"02-": "none",
			"03-": "01, 02",
			"04-": "02",
			"05-": "02",
			"06-": "02, 04",
			"07-": "03, 04, 05, 06",
			"08-": "07",
			"09-": "08",
			"10-": "09",
		}
		issuesDir := filepath.Join(repoRoot, ".scratch", "proto-contract-gateway-foundation", "issues")
		entries, err := os.ReadDir(issuesDir)
		require.NoError(t, err)
		for prefix, want := range expectedDeps {
			var matched string
			for _, ent := range entries {
				if strings.HasPrefix(ent.Name(), prefix) {
					matched = ent.Name()
					break
				}
			}
			require.NotEmpty(t, matched)
			raw, err := os.ReadFile(filepath.Join(issuesDir, matched))
			require.NoError(t, err)
			require.Contains(t, string(raw), "Blocked by: "+want, "工单 %s 依赖链与 spec 不一致", matched)
		}
	})

	t.Run("F01_TriageTargetDeliverablesExist", func(t *testing.T) {
		targets := []string{
			filepath.Join(repoRoot, "services", "gateway", "internal", "middleware", "auth.go"),
			filepath.Join(repoRoot, "services", "gateway", "internal", "handler", "routes.go"),
			filepath.Join(repoRoot, "docs", "adr", "0005-proto-contract-driven-gateway-and-rpc-policy.md"),
			filepath.Join(repoRoot, "GLOSSARY.md"),
			filepath.Join(repoRoot, "docs", "service-foundation-contract.md"),
			filepath.Join(repoRoot, "docs", "rpc-oauth2.md"),
			filepath.Join(repoRoot, "AGENTS.md"),
		}
		for _, p := range targets {
			_, err := os.Stat(p)
			require.NoError(t, err, "目标交付文件应存在: %s", p)
		}
	})

	// -------------------------------------------------------------------------
	// F02: contract.proto & check-proto Fix (02)
	// -------------------------------------------------------------------------
	t.Run("F02_ContractProtoDefines50001To50010", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(repoRoot, "api", "proto", "blade", "v1", "contract.proto"))
		require.NoError(t, err, "api/proto/blade/v1/contract.proto 必须存在")
		text := string(raw)
		assert.Contains(t, text, "package blade.v1;")
		assert.NotRegexp(t, `(?m)^service\s+`, text, "contract.proto 为纯元模型文件，不应定义 service")
		for _, opt := range []string{"google.protobuf.ServiceOptions", "google.protobuf.MethodOptions", "google.protobuf.FieldOptions"} {
			assert.Contains(t, text, opt)
		}
		for _, enumName := range []string{"JsonNaming", "BackendAuthMode", "RpcIdentity", "AccessLevel", "PermissionMode", "RequestMode", "ResponseMode", "IdempotentMode", "TenantMode", "ErrorProfile"} {
			assert.Contains(t, text, enumName)
		}
		for _, id := range []int{50001, 50002, 50003} {
			assert.Contains(t, text, fmt.Sprintf("= %d;", id), "扩展号段 %d 应声明在 contract.proto", id)
		}
		extendRe := regexp.MustCompile(`(?s)extend\s+google\.protobuf\.[A-Za-z]+\s*\{([^}]*)\}`)
		numRe := regexp.MustCompile(`=\s*(\d+)\s*;`)
		extendBlocks := extendRe.FindAllStringSubmatch(text, -1)
		require.Len(t, extendBlocks, 3, "contract.proto 应声明 ServiceOptions / MethodOptions / FieldOptions 三组扩展")
		var declaredExtCount int
		for _, blk := range extendBlocks {
			for _, nm := range numRe.FindAllStringSubmatch(blk[1], -1) {
				extID, convErr := strconv.Atoi(nm[1])
				require.NoError(t, convErr)
				require.GreaterOrEqual(t, extID, 50001, "contract.proto 扩展号 %d 不得小于 50001", extID)
				require.LessOrEqual(t, extID, 50010, "contract.proto 扩展号 %d 必须落在保留区间 [50001, 50010]", extID)
				declaredExtCount++
			}
		}
		require.GreaterOrEqual(t, declaredExtCount, 3)
	})

	t.Run("F02_ContractPbGoExistsWithoutGrpcStub", func(t *testing.T) {
		pbPath := filepath.Join(repoRoot, "api", "proto", "blade", "v1", "contract.pb.go")
		_, err := os.Stat(pbPath)
		require.NoError(t, err, "contract.pb.go 应存在")
		e2eContractParseGoFile(t, pbPath)
		_, grpcErr := os.Stat(filepath.Join(repoRoot, "api", "proto", "blade", "v1", "contract_grpc.pb.go"))
		require.Error(t, grpcErr)
		require.True(t, os.IsNotExist(grpcErr), "无 service 的 contract.proto 不应生成 contract_grpc.pb.go")
	})

	t.Run("F02_CheckProtoPS1_PassesPinnedToolchain", func(t *testing.T) {
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check-proto.ps1")
		require.NoError(t, err, "check-proto.ps1 应通过: %s", out)
		assert.Contains(t, out, "Protobuf regeneration matches all committed stubs.")
	})

	t.Run("F02_CheckProtoScriptsSupportServiceLessProto", func(t *testing.T) {
		psRaw, err := os.ReadFile(filepath.Join(repoRoot, "scripts", "check-proto.ps1"))
		require.NoError(t, err)
		shRaw, err := os.ReadFile(filepath.Join(repoRoot, "scripts", "check-proto.sh"))
		require.NoError(t, err)
		assert.Contains(t, string(psRaw), "service", "check-proto.ps1 应先检测 service 声明再比对 _grpc.pb.go")
		assert.Contains(t, string(shRaw), "service", "check-proto.sh 应先检测 service 声明再比对 _grpc.pb.go")
	})

	t.Run("F02_APIModuleVetAndTestPass", func(t *testing.T) {
		apiDir := filepath.Join(repoRoot, "api")
		out, err := e2eContractRunCmd(ctx, t, apiDir, nil, "go", "vet", "./...")
		require.NoError(t, err, "api go vet 失败: %s", out)
		out, err = e2eContractRunCmd(ctx, t, apiDir, nil, "go", "test", "-count=1", "./...")
		require.NoError(t, err, "api go test 失败: %s", out)
	})

	// -------------------------------------------------------------------------
	// F03: pkg/contract Registry & Invariants (02)
	// -------------------------------------------------------------------------
	t.Run("F03_PkgContractGodocAndZeroServiceCoupling", func(t *testing.T) {
		e2eContractVerifyPackageGodoc(t, filepath.Join(repoRoot, "pkg", "contract"))
	})

	t.Run("F03_PkgContractUnitTestsPass", func(t *testing.T) {
		pkgDir := filepath.Join(repoRoot, "pkg")
		out, err := e2eContractRunCmd(ctx, t, pkgDir, nil, "go", "test", "-v", "-count=1", "./contract/...")
		require.NoError(t, err, "pkg/contract 单测失败: %s", out)
		assert.Contains(t, out, "--- PASS:")
	})

	t.Run("F03_All11ServicesAnd244RPCsAnnotated", func(t *testing.T) {
		items := e2eContractExpectedServices()
		require.Len(t, items, 11)
		totalRPCs := 0
		for _, item := range items {
			svcs := item.Descriptor.Services()
			var found bool
			for i := 0; i < svcs.Len(); i++ {
				s := svcs.Get(i)
				if string(s.Name()) != item.Service {
					continue
				}
				found = true
				require.Equal(t, item.ExpectedRPCs, s.Methods().Len(), "服务 %s RPC 数量不符", item.Service)
				totalRPCs += s.Methods().Len()
				svcOpts := s.Options()
				require.NotNil(t, svcOpts)
				require.True(t, e2eContractHasExtension(svcOpts, 50001, "blade.v1.service"), "服务 %s 编译描述符缺少 blade.v1.service (50001) 扩展注解", item.Service)
				for j := 0; j < s.Methods().Len(); j++ {
					m := s.Methods().Get(j)
					mOpts := m.Options()
					require.NotNil(t, mOpts)
					require.True(t, e2eContractHasExtension(mOpts, 50002, "blade.v1.method"), "RPC %s.%s 缺少 blade.v1.method (50002) 契约注解", item.Service, m.Name())
				}
			}
			require.True(t, found, "未在描述符找到服务 %s", item.Service)

			protoRaw, err := os.ReadFile(filepath.Join(repoRoot, filepath.FromSlash(item.RelPath)))
			require.NoError(t, err)
			protoText := string(protoRaw)
			assert.Contains(t, protoText, "blade.v1.service", "%s 必须声明 blade.v1.service", item.RelPath)
			assert.Contains(t, protoText, `logical_service: "`+item.LogicalService+`"`)
			assert.Contains(t, protoText, item.BackendAuth)
			if item.JSONNaming != "" {
				assert.Contains(t, protoText, item.JSONNaming)
			}
			rpcNames := e2eContractParseProtoMethodNames(protoText)
			require.Len(t, rpcNames, item.ExpectedRPCs)
		}
		require.Equal(t, 244, totalRPCs)
	})

	t.Run("F03_HTTPRoutesAndPublicPathsConsistent", func(t *testing.T) {
		rawOpenAPI, err := os.ReadFile(filepath.Join(repoRoot, "api", "openapi", "openapi.yaml"))
		require.NoError(t, err)
		var doc struct {
			Paths map[string]map[string]map[string]any `yaml:"paths"`
		}
		require.NoError(t, yaml.Unmarshal(rawOpenAPI, &doc))
		var publicOps int
		for path, item := range doc.Paths {
			for method, op := range item {
				if !strings.Contains(" get post put patch delete ", " "+method+" ") {
					continue
				}
				access, _ := op["x-access"].(string)
				require.Contains(t, []string{"public", "authenticated", "permission"}, access, "%s %s x-access 非法", method, path)
				if access == "public" {
					publicOps++
				}
			}
		}
		require.GreaterOrEqual(t, publicOps, 10, "OpenAPI 应声明全部公开接口")
	})

	t.Run("F03_SpecialFieldAnnotationsInProto", func(t *testing.T) {
		payFile := commercev1.File_api_proto_commerce_v1_payment_proto
		payMsgs := payFile.Messages()

		checkoutReq := payMsgs.ByName("CheckoutRechargeRequest")
		require.NotNil(t, checkoutReq, "payment.proto 应包含 CheckoutRechargeRequest")
		clientIPField := checkoutReq.Fields().ByName("client_ip")
		require.NotNil(t, clientIPField, "CheckoutRechargeRequest 应包含 client_ip 字段")
		clientIPOpts, ok := proto.GetExtension(clientIPField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		require.True(t, ok && clientIPOpts != nil, "CheckoutRechargeRequest.client_ip 应声明 blade.v1.field")
		assert.True(t, clientIPOpts.GetServerInjected(), "CheckoutRechargeRequest.client_ip 应声明 server_injected=true")

		for _, msgName := range []string{"SavePaymentMerchantRequest", "ReplacePaymentCredentialRequest"} {
			msg := payMsgs.ByName(protoreflect.Name(msgName))
			require.NotNil(t, msg, "payment.proto 应包含 %s", msgName)
			credField := msg.Fields().ByName("credential_fields")
			require.NotNil(t, credField, "%s 应包含 credential_fields 字段", msgName)
			credOpts, ok := proto.GetExtension(credField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
			require.True(t, ok && credOpts != nil, "%s.credential_fields 应声明 blade.v1.field", msgName)
			assert.True(t, credOpts.GetWriteOnly(), "%s.credential_fields 应声明 write_only=true", msgName)
		}

		saveMerchantMsg := payMsgs.ByName("SavePaymentMerchantRequest")
		require.NotNil(t, saveMerchantMsg)
		channelField := saveMerchantMsg.Fields().ByName("channel")
		require.NotNil(t, channelField)
		channelOpts, ok := proto.GetExtension(channelField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		require.True(t, ok && channelOpts != nil)
		assert.True(t, channelOpts.GetRequired(), "SavePaymentMerchantRequest.channel 应声明 required=true")

		replaceCredMsg := payMsgs.ByName("ReplacePaymentCredentialRequest")
		require.NotNil(t, replaceCredMsg)
		idField := replaceCredMsg.Fields().ByName("id")
		require.NotNil(t, idField)
		idOpts, ok := proto.GetExtension(idField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		require.True(t, ok && idOpts != nil)
		assert.True(t, idOpts.GetRequired(), "ReplacePaymentCredentialRequest.id 应声明 required=true")

		paySvc := payFile.Services().ByName("CommercePaymentService")
		require.NotNil(t, paySvc, "payment.proto 应包含 CommercePaymentService")
		notifyMethod := paySvc.Methods().ByName("NotifyPayment")
		require.NotNil(t, notifyMethod, "CommercePaymentService 应包含 NotifyPayment")
		notifyOpts, ok := proto.GetExtension(notifyMethod.Options(), bladev1.E_Method).(*bladev1.MethodOptions)
		require.True(t, ok && notifyOpts != nil && notifyOpts.GetHttp() != nil, "NotifyPayment 应声明 blade.v1.method.http")
		assert.True(t, notifyOpts.GetHttp().GetCustomHandler(), "NotifyPayment 应声明 custom_handler=true")
		require.NotEmpty(t, notifyOpts.GetHttp().GetAdditionalBindings(), "NotifyPayment 应声明 additional_bindings")
		assert.True(t, notifyOpts.GetHttp().GetAdditionalBindings()[0].GetCustomHandler(), "NotifyPayment.additional_bindings[0] 应声明 custom_handler=true")

		ossConfigMsg := resourcev1.File_api_proto_resource_v1_resource_proto.Messages().ByName("OssConfigInfo")
		require.NotNil(t, ossConfigMsg, "resource.proto 应包含 OssConfigInfo")
		secretKeyField := ossConfigMsg.Fields().ByName("secret_key")
		require.NotNil(t, secretKeyField, "OssConfigInfo 应包含 secret_key 字段")
		secretKeyOpts, ok := proto.GetExtension(secretKeyField.Options(), bladev1.E_Field).(*bladev1.FieldOptions)
		require.True(t, ok && secretKeyOpts != nil, "OssConfigInfo.secret_key 应声明 blade.v1.field")
		assert.Equal(t, "secret", secretKeyOpts.GetMask(), "OssConfigInfo.secret_key 应对敏感字段声明 mask=\"secret\"")
	})

	// -------------------------------------------------------------------------
	// F04: RPC Policy Compiler & Sync CLI (03)
	// -------------------------------------------------------------------------
	t.Run("F04_SyncRPCPoliciesCheckPasses", func(t *testing.T) {
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "run", "./scripts/sync-rpc-policies.go", "-check")
		require.NoError(t, err, "sync-rpc-policies -check 失败: %s", out)
	})

	t.Run("F04_ScriptsSyncRPCPoliciesTestsPass", func(t *testing.T) {
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "test", "-v", "-count=1", "./scripts/sync-rpc-policies.go", "./scripts/sync-rpc-policies_test.go")
		require.NoError(t, err, "sync-rpc-policies_test.go 失败: %s", out)
		assert.Contains(t, out, "--- PASS:")
	})

	t.Run("F04_PoliciesJSONSchemaAndScopeInvariants", func(t *testing.T) {
		rules := e2eContractReadPolicies(t, repoRoot)
		require.NotEmpty(t, rules)
		scopeRe := regexp.MustCompile(`^blade\.rpc\.[a-z0-9.-]+$`)
		for i, r := range rules {
			require.NotEmpty(t, r.Target, "rule[%d] target 不能为空", i)
			require.NotEmpty(t, r.Methods, "rule[%d] methods 不能为空", i)
			require.NotEmpty(t, r.Callers, "rule[%d] callers 不能为空", i)
			require.Contains(t, []string{"user", "machine", "either"}, r.Identity, "rule[%d] identity 非法", i)
			require.Regexp(t, scopeRe, r.Scope, "rule[%d] scope 非法: %s", i, r.Scope)
			require.NotEqual(t, "blade.rpc.machine", r.Scope, "scope 不得使用保留机器域名称")
		}
	})

	t.Run("F04_PoliciesJSONWildcardOrderingAndExceptions", func(t *testing.T) {
		rules := e2eContractReadPolicies(t, repoRoot)
		indexOfMethod := func(target, method string) int {
			for i, r := range rules {
				if r.Target == target && slices.Contains(r.Methods, method) {
					return i
				}
			}
			return -1
		}
		notifyIdx := indexOfMethod("commerce", "/commerce.v1.CommercePaymentService/NotifyPayment")
		payWildIdx := indexOfMethod("commerce", "/commerce.v1.CommercePaymentService/*")
		require.GreaterOrEqual(t, notifyIdx, 0)
		require.Greater(t, payWildIdx, notifyIdx, "NotifyPayment 精确规则必须排在 CommercePaymentService/* 之前")

		getTenantIdx := indexOfMethod("system", "/system.v1.SystemService/GetTenant")
		sysWildIdx := indexOfMethod("system", "/system.v1.SystemService/*")
		require.GreaterOrEqual(t, getTenantIdx, 0)
		require.Greater(t, sysWildIdx, getTenantIdx, "GetTenant 精确例外必须排在 SystemService/* 之前")

		for _, r := range rules {
			for _, pat := range r.Methods {
				if strings.HasSuffix(pat, "/*") {
					require.Equal(t, []string{"gateway"}, r.Callers, "非网关内部调用方绝不能使用通配符 %s", pat)
				}
			}
		}
	})

	t.Run("F04_PoliciesJSONCoversAll244RPCs", func(t *testing.T) {
		rules := e2eContractReadPolicies(t, repoRoot)
		methods := e2eContractAllProtoMethods()
		require.Len(t, methods, 244)
		for m := range methods {
			var covered bool
			for _, r := range rules {
				for _, pat := range r.Methods {
					if pat == m || (strings.HasSuffix(pat, "/*") && strings.HasPrefix(m, strings.TrimSuffix(pat, "*"))) {
						covered = true
						break
					}
				}
				if covered {
					break
				}
			}
			require.True(t, covered, "RPC %s 未被 deploy/rpc/policies.json 覆盖", m)
		}
		for _, r := range rules {
			for _, pat := range r.Methods {
				if !strings.HasSuffix(pat, "/*") {
					require.True(t, methods[pat], "policies.json 包含无效或过期精确方法 %s", pat)
				}
			}
		}
	})

	// -------------------------------------------------------------------------
	// F05: Declarative Gateway Kernel & Codegen (04)
	// -------------------------------------------------------------------------
	t.Run("F05_PkgGatewayGodocAndUnitTestsPass", func(t *testing.T) {
		e2eContractVerifyPackageGodoc(t, filepath.Join(repoRoot, "pkg", "gateway"))
		pkgDir := filepath.Join(repoRoot, "pkg")
		out, err := e2eContractRunCmd(ctx, t, pkgDir, nil, "go", "test", "-v", "-count=1", "./gateway/...")
		require.NoError(t, err, "pkg/gateway 单测失败: %s", out)
		assert.Contains(t, out, "--- PASS:")
	})

	t.Run("F05_GenGatewayCheckPasses", func(t *testing.T) {
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "run", "./scripts/gen-gateway.go", "-check")
		require.NoError(t, err, "gen-gateway -check 失败: %s", out)
	})

	t.Run("F05_ContractRuntimeAndGeneratedBindingsExist", func(t *testing.T) {
		handlerDir := filepath.Join(repoRoot, "services", "gateway", "internal", "handler")
		_, err := os.Stat(filepath.Join(handlerDir, "contract_runtime.go"))
		require.NoError(t, err, "contract_runtime.go 必须存在")
		entries, err := os.ReadDir(handlerDir)
		require.NoError(t, err)
		var genFiles []string
		for _, ent := range entries {
			if strings.HasSuffix(ent.Name(), "_contract_gen.go") {
				genFiles = append(genFiles, ent.Name())
				raw, readErr := os.ReadFile(filepath.Join(handlerDir, ent.Name()))
				require.NoError(t, readErr)
				assert.NotContains(t, string(raw), "FulfillmentService", "gateway_exposed: false 的 FulfillmentService 不得生成网关路由绑定")
			}
		}
		require.GreaterOrEqual(t, len(genFiles), 7, "应为所有暴露的业务域生成 *_contract_gen.go")
	})

	t.Run("F05_StrictJSONAndDefaultValuesPreservedLive", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		payload := `{"enabled":false,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":false,"apply_tier_bonus":false,"quick_amounts_fen":["1000"],"revision":"0"}`
		w := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/custom-policy/submit", adminTok, "000000", "application/json", payload)
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		env := s.decodeEnvelope(t, w)
		require.Equal(t, true, env["success"], w.Body.String())
		data := env["data"].(map[string]any)
		enabledVal, hasEnabled := data["enabled"].(bool)
		require.True(t, hasEnabled, "EmitDefaultValues 应保留 false 字段")
		require.False(t, enabledVal)
		intOnly, hasIntOnly := data["integer_yuan_only"].(bool)
		require.True(t, hasIntOnly)
		require.False(t, intOnly)
	})

	t.Run("F05_GatewayHandlerUnitTestsPass", func(t *testing.T) {
		gwDir := filepath.Join(repoRoot, "services", "gateway")
		out, err := e2eContractRunCmd(ctx, t, gwDir, nil, "go", "test", "-count=1", "./internal/handler/...")
		require.NoError(t, err, "gateway/internal/handler 单测失败: %s", out)
	})

	// -------------------------------------------------------------------------
	// F06: Server Contract Auth Interceptor (05)
	// -------------------------------------------------------------------------
	t.Run("F06_PkgRPCContractAuthGodocAndTestsPass", func(t *testing.T) {
		contractAuthPath := filepath.Join(repoRoot, "pkg", "rpc", "contract_auth.go")
		_, err := os.Stat(contractAuthPath)
		require.NoError(t, err, "pkg/rpc/contract_auth.go 必须存在")
		_, f := e2eContractParseGoFile(t, contractAuthPath)
		var hasNew, hasTargetDept bool
		for _, decl := range f.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
				if fn.Name.Name == "NewContractAuthInterceptor" {
					hasNew = true
				}
				if fn.Name.Name == "TargetDeptFromContext" {
					hasTargetDept = true
				}
			}
		}
		require.True(t, hasNew && hasTargetDept)
		pkgDir := filepath.Join(repoRoot, "pkg")
		out, err := e2eContractRunCmd(ctx, t, pkgDir, nil, "go", "test", "-v", "-count=1", "./rpc/...")
		require.NoError(t, err, "pkg/rpc 单测失败: %s", out)
	})

	t.Run("F06_CommerceWiredWithContractAuthInterceptor", func(t *testing.T) {
		var wired bool
		err := filepath.WalkDir(filepath.Join(repoRoot, "services", "commerce", "internal"), func(path string, d os.DirEntry, walkErr error) error {
			if walkErr != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return walkErr
			}
			raw, readErr := os.ReadFile(path)
			if readErr != nil {
				return readErr
			}
			if strings.Contains(string(raw), "NewContractAuthInterceptor") {
				wired = true
			}
			return nil
		})
		require.NoError(t, err)
		require.True(t, wired, "services/commerce 必须接入 NewContractAuthInterceptor")
	})

	t.Run("F06_StandardServicesWiredWithContractAuthInterceptor", func(t *testing.T) {
		for _, svcName := range []string{"vpn", "ai", "desk", "resource", "system"} {
			var wired bool
			err := filepath.WalkDir(filepath.Join(repoRoot, "services", svcName, "internal"), func(path string, d os.DirEntry, walkErr error) error {
				if walkErr != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
					return walkErr
				}
				raw, readErr := os.ReadFile(path)
				if readErr != nil {
					return readErr
				}
				if strings.Contains(string(raw), "NewContractAuthInterceptor") {
					wired = true
				}
				return nil
			})
			require.NoError(t, err)
			require.True(t, wired, "services/%s 必须接入 NewContractAuthInterceptor", svcName)
		}
	})

	t.Run("F06_RealtimeResolveLiveDataScopeAndRevocation", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		before := s.businessAccessCalls.Load()
		w := s.doHTTP(t, http.MethodGet, "/blade-commerce/category/list", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, w.Code)
		env := s.decodeEnvelope(t, w)
		require.Equal(t, true, env["success"], w.Body.String())
		require.Greater(t, s.businessAccessCalls.Load(), before, "REALTIME_RESOLVE 必须实时调用 System.ResolveBusinessAccess")
	})

	t.Run("F06_GatewayDelegatedSkipsResolveBusinessAccess", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		before := s.businessAccessCalls.Load()
		w := s.doHTTP(t, http.MethodPost, "/blade-desk/notice/submit", adminTok, "000000", "application/json", `{"title":"委托模式公告","category":1,"release_time":"2026-12-03 10:00:00","content":"ok","status":1}`)
		require.Equal(t, http.StatusOK, w.Code)
		env := s.decodeEnvelope(t, w)
		require.Equal(t, true, env["success"], w.Body.String())
		require.Equal(t, before, s.businessAccessCalls.Load(), "GATEWAY_DELEGATED 不应额外触发 ResolveBusinessAccess")
	})

	// -------------------------------------------------------------------------
	// F07: OpenAPI 3.0.3 Generator (06)
	// -------------------------------------------------------------------------
	t.Run("F07_GenOpenAPICheckPasses", func(t *testing.T) {
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "run", "./scripts/gen-openapi.go", "-check")
		require.NoError(t, err, "gen-openapi -check 失败: %s", out)
	})

	t.Run("F07_ScriptsGenOpenAPITestsPass", func(t *testing.T) {
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "test", "-v", "-count=1", "./scripts/gen-openapi.go", "./scripts/gen-openapi_test.go")
		require.NoError(t, err, "gen-openapi_test.go 失败: %s", out)
	})

	t.Run("F07_LiveOpenAPIEndpointMatchesDiskAndRefsResolve", func(t *testing.T) {
		s := e2eContractNewStack(t)
		w := s.doHTTP(t, http.MethodGet, "/openapi.yaml", "", "", "", "")
		require.Equal(t, http.StatusOK, w.Code)
		assert.Contains(t, w.Header().Get("Content-Type"), "application/yaml")
		diskRaw, err := os.ReadFile(filepath.Join(repoRoot, "api", "openapi", "openapi.yaml"))
		require.NoError(t, err)
		require.Equal(t, diskRaw, w.Body.Bytes(), "在线 /openapi.yaml 必须与磁盘 api/openapi/openapi.yaml 逐字节一致")
		require.Equal(t, openapi.SpecYAML, w.Body.Bytes())

		var doc map[string]any
		require.NoError(t, yaml.Unmarshal(w.Body.Bytes(), &doc))
		assert.Equal(t, "3.0.3", doc["openapi"])
		e2eContractResolveOpenAPIRefs(t, doc)
	})

	t.Run("F07_OpenAPIRouteAndExtensionCoverage", func(t *testing.T) {
		s := e2eContractNewStack(t)
		var doc struct {
			Security []any                                `yaml:"security"`
			Paths    map[string]map[string]map[string]any `yaml:"paths"`
		}
		require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
		paramRe := regexp.MustCompile(`/:([A-Za-z_][A-Za-z_0-9]*)`)
		routes := s.server.Routes()
		require.Greater(t, len(routes), 100)
		seen := make(map[string]bool)
		for _, rt := range routes {
			m := strings.ToLower(rt.Method)
			p := paramRe.ReplaceAllString(rt.Path, "/{${1}}")
			op, ok := doc.Paths[p][m]
			require.True(t, ok, "路由 %s %s 未出现在 OpenAPI", rt.Method, rt.Path)
			require.NotEmpty(t, op["responses"])
			if strings.HasPrefix(p, "/blade-") {
				if !e2eContractIsGatewayNativeOpenAPIRoute(rt.Method, p) {
					require.NotEmpty(t, op["x-rpc"], "%s %s 缺少 x-rpc", rt.Method, rt.Path)
				}
				access, _ := op["x-access"].(string)
				require.Contains(t, []string{"public", "authenticated", "permission"}, access, "%s %s 缺少或非法 x-access", rt.Method, rt.Path)
				if access == "public" {
					sec, secOk := op["security"].([]any)
					require.True(t, secOk && len(sec) == 0, "%s %s x-access=public 的 security 必须显式为空数组 []", rt.Method, rt.Path)
				} else {
					if secRaw, hasSec := op["security"]; hasSec {
						sec, secOk := secRaw.([]any)
						require.True(t, secOk && len(sec) > 0, "%s %s x-access=%s 的操作级 security 不得为空", rt.Method, rt.Path, access)
					} else {
						require.NotEmpty(t, doc.Security, "%s %s x-access=%s 未声明操作级 security 且全局 security 为空", rt.Method, rt.Path, access)
					}
				}
				if access == "permission" {
					require.NotEmpty(t, op["x-permissions"], "%s %s x-access=permission 必须声明 x-permissions", rt.Method, rt.Path)
				}
			}
			seen[m+" "+p] = true
		}
		for p, item := range doc.Paths {
			for m := range item {
				if strings.Contains(" get post put patch delete ", " "+m+" ") {
					require.True(t, seen[m+" "+p], "OpenAPI 存在未注册路由 %s %s", m, p)
				}
			}
		}
	})

	t.Run("F07_OpenAPIFieldContractsWriteOnlyServerInjectedIDString", func(t *testing.T) {
		var doc struct {
			Components struct {
				Schemas map[string]struct {
					Properties map[string]map[string]any `yaml:"properties"`
				} `yaml:"schemas"`
			} `yaml:"components"`
		}
		require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
		var foundWriteOnly, foundCheckout, foundIDString bool
		for name, schema := range doc.Components.Schemas {
			if prop, ok := schema.Properties["credential_fields"]; ok {
				foundWriteOnly = true
				assert.Equal(t, true, prop["writeOnly"], "Schema %s credential_fields 应标记 writeOnly: true", name)
			}
			if strings.Contains(name, "CheckoutRechargeRequest") {
				foundCheckout = true
				_, hasClientIP := schema.Properties["client_ip"]
				assert.False(t, hasClientIP, "server_injected 字段 client_ip 不应出现在请求 Schema %s", name)
				if pkgIDProp, ok := schema.Properties["package_id"]; ok {
					assert.Equal(t, "string", pkgIDProp["type"], "Schema %s package_id (id_string) 应为 string 类型", name)
					desc, _ := pkgIDProp["description"].(string)
					assert.Contains(t, desc, "十进制", "Schema %s package_id 应包含十进制 ID 说明", name)
					foundIDString = true
				}
			}
			if strings.Contains(name, "PaymentMerchant") {
				if idProp, ok := schema.Properties["id"]; ok {
					assert.Equal(t, "string", idProp["type"], "Schema %s id (id_string) 应为 string 类型", name)
					desc, _ := idProp["description"].(string)
					assert.Contains(t, desc, "十进制", "Schema %s id 应包含十进制 ID 说明", name)
					foundIDString = true
				}
			}
		}
		require.True(t, foundWriteOnly, "OpenAPI 应包含带 writeOnly 的凭据字段 Schema")
		require.True(t, foundCheckout, "OpenAPI 应包含 CheckoutRechargeRequest Schema")
		require.True(t, foundIDString, "OpenAPI 应包含 id_string 约束对应的十进制 string Schema 字段")
	})

	// -------------------------------------------------------------------------
	// F08: Pilot Domain Migration (07: Commerce + Payment, 68 RPCs)
	// -------------------------------------------------------------------------
	t.Run("F08_CommerceAndPayment68RPCsAnnotated", func(t *testing.T) {
		items := e2eContractExpectedServices()
		var count int
		for _, item := range items {
			if item.LogicalService == "commerce" {
				count += item.ExpectedRPCs
				raw, err := os.ReadFile(filepath.Join(repoRoot, filepath.FromSlash(item.RelPath)))
				require.NoError(t, err)
				assert.Contains(t, string(raw), "SNAKE_CASE")
				assert.Contains(t, string(raw), "REALTIME_RESOLVE")
				assert.Contains(t, string(raw), "COMMERCE_FIXED")
			}
		}
		require.Equal(t, 68, count)
	})

	t.Run("F08_CommerceLegacyArtifactsDeleted", func(t *testing.T) {
		deleted := []string{
			filepath.Join(repoRoot, "api", "openapi", "commerce-payment.json"),
			filepath.Join(repoRoot, "api", "proto", "commerce", "v1", "http-contract.json"),
			filepath.Join(repoRoot, "api", "proto", "commerce", "v1", "payment_permissions.go"),
		}
		for _, p := range deleted {
			_, err := os.Stat(p)
			require.True(t, os.IsNotExist(err), "旧孤立契约文件必须已删除: %s", p)
		}
	})

	t.Run("F08_CommerceGeneratedBindingsAndTestsPass", func(t *testing.T) {
		handlerDir := filepath.Join(repoRoot, "services", "gateway", "internal", "handler")
		entries, err := os.ReadDir(handlerDir)
		require.NoError(t, err)
		var hasCommerceGen bool
		for _, ent := range entries {
			if strings.Contains(ent.Name(), "commerce") && strings.HasSuffix(ent.Name(), "_contract_gen.go") {
				hasCommerceGen = true
			}
		}
		require.True(t, hasCommerceGen, "应生成商城/支付网关绑定文件")
		out, err := e2eContractRunCmd(ctx, t, filepath.Join(repoRoot, "services", "commerce"), nil, "go", "test", "-count=1", "./...")
		require.NoError(t, err, "services/commerce 单测失败: %s", out)
	})

	t.Run("F08_CommercePaymentLiveEndpointsHappyPath", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		w := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/merchant/submit", adminTok, "000000", "application/json",
			`{"channel":"ALIPAY","merchant_ref":"m-001","app_ref":"app-001","name":"支付宝主力","enabled":true,"revision":"0","credential_fields":{"app_private_key":"top-secret-pem"}}`)
		require.Equal(t, http.StatusOK, w.Code)
		require.NotContains(t, w.Body.String(), "top-secret-pem")
		require.Contains(t, w.Body.String(), `"credential_configured":true`)

		wGet := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/settings", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wGet.Code)
		require.Equal(t, "no-store", wGet.Header().Get("Cache-Control"))
		require.NotContains(t, wGet.Body.String(), "top-secret-pem")
	})

	t.Run("F08_SaberCommerceScriptsPass", func(t *testing.T) {
		saberRoot := e2eContractSaberRoot(t)
		out, err := e2eContractRunCmd(ctx, t, saberRoot, nil, "node", "--test", "scripts/commerce-admin.test.mjs", "scripts/commerce-recharge.test.mjs")
		require.NoError(t, err, "Saber 商城回归测试失败: %s", out)
	})

	// -------------------------------------------------------------------------
	// F09: Standard Domains Rollout (08: 7 Services, 75 RPCs)
	// -------------------------------------------------------------------------
	t.Run("F09_SevenStandardServices75RPCsAnnotated", func(t *testing.T) {
		targets := map[string]bool{
			"VPNService": true, "FulfillmentService": true, "AIService": true,
			"DeskService": true, "ReportService": true, "SettingsService": true, "ResourceService": true,
		}
		var count int
		for _, item := range e2eContractExpectedServices() {
			if targets[item.Service] {
				count += item.ExpectedRPCs
			}
		}
		require.Equal(t, 75, count)
	})

	t.Run("F09_VPNAndSettingsCamelCaseLive", func(t *testing.T) {
		s := e2eContractNewStack(t)
		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")
		w := s.doHTTP(t, http.MethodGet, "/blade-vpn/subscriptions/mine?current=1&size=10", buyerTok, "000000", "", "")
		require.Equal(t, http.StatusOK, w.Code)
		body := w.Body.String()
		require.Contains(t, body, `"durationDays":30`)
		require.Contains(t, body, `"quotaBytes":"107374182400"`)
		require.NotContains(t, body, `"duration_days"`)

		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		wSet := s.doHTTP(t, http.MethodGet, "/blade-vpn/settings/list", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wSet.Code)
		require.Equal(t, "no-store", wSet.Header().Get("Cache-Control"))
		require.Contains(t, wSet.Body.String(), `"displayName"`)

		wFeatures := s.doHTTP(t, http.MethodGet, "/blade-settings/features?mode=cached", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wFeatures.Code)
		require.Equal(t, "no-store", wFeatures.Header().Get("Cache-Control"))
		require.Contains(t, wFeatures.Body.String(), `"canEdit":true`)

		wDoc := s.doHTTP(t, http.MethodGet, "/blade-settings/doc/general", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wDoc.Code)
		require.Equal(t, "no-store", wDoc.Header().Get("Cache-Control"))
		require.Contains(t, wDoc.Body.String(), `"siteName":"staratlas"`)

		wPub := s.doHTTP(t, http.MethodGet, "/blade-system/public/site-config", "", "", "", "")
		require.Equal(t, http.StatusOK, wPub.Code)
		require.Equal(t, "no-store", wPub.Header().Get("Cache-Control"))
		require.Contains(t, wPub.Body.String(), `"docVersions"`)
		require.NotContains(t, wPub.Body.String(), `"authSecurity"`)
	})

	t.Run("F09_FulfillmentHiddenFromGatewayAndMachineOnly", func(t *testing.T) {
		rules := e2eContractReadPolicies(t, repoRoot)
		for _, item := range e2eContractExpectedServices() {
			if item.Service != "FulfillmentService" {
				continue
			}
			for j := 0; j < item.Descriptor.Services().Get(0).Methods().Len(); j++ {
				m := "/" + string(item.Descriptor.Services().Get(0).FullName()) + "/" + string(item.Descriptor.Services().Get(0).Methods().Get(j).Name())
				_, gwAllowed := e2eContractResolvePolicy(rules, "vpn", m, "gateway")
				require.False(t, gwAllowed, "FulfillmentService 不得允许 gateway 调用: %s", m)
				cRule, cAllowed := e2eContractResolvePolicy(rules, "vpn", m, "commerce")
				require.True(t, cAllowed, "FulfillmentService 应允许 commerce 调用: %s", m)
				require.Equal(t, "machine", cRule.Identity)
			}
		}
		require.NotContains(t, string(openapi.SpecYAML), "FulfillmentService")
	})

	t.Run("F09_DeskSSEResourceAttachAndAIPromptLive", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")

		// 1. Desk 公告发布、SSE 流建立与实时事件推送
		streamCtx, streamCancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer streamCancel()
		streamReq := httptest.NewRequest(http.MethodGet, "/blade-desk/notice/stream", nil).WithContext(streamCtx)
		streamReq.Header.Set("Blade-Auth", "bearer "+adminTok)
		streamReq.Header.Set("Blade-Tenant-Id", "000000")
		streamW := httptest.NewRecorder()
		s.server.ServeHTTP(streamW, streamReq)
		require.Equal(t, http.StatusOK, streamW.Code)
		require.Contains(t, streamW.Header().Get("Content-Type"), "text/event-stream")
		require.Contains(t, streamW.Body.String(), "event: connected")

		sseClient, unreg := s.svcCtx.SSEHub.Register("000000", 1001)
		defer unreg()
		wNotice := s.doHTTP(t, http.MethodPost, "/blade-desk/notice/submit", adminTok, "000000", "application/json",
			`{"title":"F09实时公告","category":1,"release_time":"2026-12-03 10:30:00","content":"f09 sse body","status":1}`)
		require.Equal(t, http.StatusOK, wNotice.Code)
		require.Equal(t, true, s.decodeEnvelope(t, wNotice)["success"], wNotice.Body.String())
		select {
		case ev := <-sseClient.Events:
			assert.Equal(t, "notice.published", ev.Event)
			assert.Contains(t, string(ev.Format()), "F09实时公告")
		case <-time.After(2 * time.Second):
			t.Fatal("Desk 发布公告后未收到 SSE 广播事件")
		}
		wNoticeList := s.doHTTP(t, http.MethodGet, "/blade-desk/notice/list?current=1&size=10", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wNoticeList.Code)
		require.Contains(t, wNoticeList.Body.String(), "F09实时公告")

		// 2. Resource 附件上传与内容读取（含安全响应头）
		var upBuf bytes.Buffer
		mw := multipart.NewWriter(&upBuf)
		fw, err := mw.CreateFormFile("file", "f09-attach.txt")
		require.NoError(t, err)
		_, err = fw.Write([]byte("f09-resource-attach-payload"))
		require.NoError(t, err)
		require.NoError(t, mw.Close())
		wUp := s.doHTTP(t, http.MethodPost, "/blade-resource/oss/endpoint/put-file", adminTok, "000000", mw.FormDataContentType(), upBuf.String())
		upEnv := s.decodeEnvelope(t, wUp)
		require.Equal(t, true, upEnv["success"], wUp.Body.String())
		objName := upEnv["data"].(map[string]any)["name"].(string)
		wAttach := s.doHTTP(t, http.MethodGet, "/blade-resource/attach/content?key="+url.QueryEscape(objName), adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wAttach.Code)
		require.Equal(t, "f09-resource-attach-payload", wAttach.Body.String())
		require.Equal(t, "nosniff", wAttach.Header().Get("X-Content-Type-Options"))
		require.Contains(t, wAttach.Header().Get("Content-Security-Policy"), "sandbox")

		// 3. AI 提示词创建
		wAI := s.doHTTP(t, http.MethodPost, "/blade-ai/prompt/create", adminTok, "000000", "application/json",
			`{"promptCode":"e2e_hello","promptName":"问候模板","promptType":"TEXT","publishMode":1,"fixedInstruction":"Be concise","userTemplate":"Hi {{name}}","variables":[{"name":"name","displayName":"名称","type":"TEXT","required":true,"maxLength":100}]}`)
		require.Equal(t, http.StatusOK, wAI.Code)
		env := s.decodeEnvelope(t, wAI)
		require.Equal(t, true, env["success"], wAI.Body.String())
	})

	t.Run("F09_SaberVPNTestsPass", func(t *testing.T) {
		saberRoot := e2eContractSaberRoot(t)
		out, err := e2eContractRunCmd(ctx, t, saberRoot, nil, "node", "--test", "scripts/vpn-subscription-presentation.test.mjs")
		require.NoError(t, err, "Saber VPN 回归测试失败: %s", out)
	})

	// -------------------------------------------------------------------------
	// F10: System & Auth Migration + Legacy Cleanup (09: 100 RPCs)
	// -------------------------------------------------------------------------
	t.Run("F10_SystemAndAuth100RPCsAnnotated", func(t *testing.T) {
		var count int
		for _, item := range e2eContractExpectedServices() {
			if item.Service == "SystemService" || item.Service == "AuthService" {
				count += item.ExpectedRPCs
			}
		}
		require.Equal(t, 100, count)
		sysRaw, err := os.ReadFile(filepath.Join(repoRoot, "api", "proto", "system", "v1", "system.proto"))
		require.NoError(t, err)
		assert.Contains(t, string(sysRaw), "VO_ADAPTER")
		assert.Contains(t, string(sysRaw), "custom_handler: true")
	})

	t.Run("F10_TransitionalLegacyFilesDeleted", func(t *testing.T) {
		for _, p := range []string{
			filepath.Join(repoRoot, "deploy", "rpc", "policies.legacy.json"),
			filepath.Join(repoRoot, "api", "openapi", "legacy.yaml"),
		} {
			_, err := os.Stat(p)
			require.True(t, os.IsNotExist(err), "过渡遗留文件必须已清零删除: %s", p)
		}
	})

	t.Run("F10_AuthMiddlewareWhitelistOnlyInfrastructure", func(t *testing.T) {
		authPath := filepath.Join(repoRoot, "services", "gateway", "internal", "middleware", "auth.go")
		_, f := e2eContractParseGoFile(t, authPath)
		var foundDecl bool
		infraAllowed := map[string]bool{
			"/ping":          true,
			"/metrics":       true,
			"/openapi.yaml":  true,
			"/healthz/live":  true,
			"/healthz/ready": true,
		}
		for _, decl := range f.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, sp := range gd.Specs {
				vs, ok := sp.(*ast.ValueSpec)
				if !ok || len(vs.Names) == 0 || vs.Names[0].Name != "DefaultBuiltinWhitelist" {
					continue
				}
				foundDecl = true
				comp, ok := vs.Values[0].(*ast.CompositeLit)
				require.True(t, ok)
				for _, elt := range comp.Elts {
					lit, ok := elt.(*ast.BasicLit)
					require.True(t, ok)
					val := strings.Trim(lit.Value, `"`)
					require.True(t, infraAllowed[val], "DefaultBuiltinWhitelist 仍残留业务路径硬编码: %s", val)
				}
			}
		}
		require.True(t, foundDecl, "未找到 DefaultBuiltinWhitelist 定义")
	})

	t.Run("F10_RoutesGoBusinessPrefixesCleaned", func(t *testing.T) {
		routesPath := filepath.Join(repoRoot, "services", "gateway", "internal", "handler", "routes.go")
		raw, err := os.ReadFile(routesPath)
		require.NoError(t, err)
		text := string(raw)
		legacyFragments := []string{
			"isCommercePath", "isCommercePaymentPath", "exactPermission",
			"commerceReplayPath", "vpnPanelPath", "vpnAccountsPath",
			"vpnPlansPath", "vpnSubscriptionsPath", "isRuntimeSettingsPath",
			`"/blade-report/"`,
		}
		for _, frag := range legacyFragments {
			assert.NotContains(t, text, frag, "routes.go 不得残留路径前缀硬编码: %s", frag)
		}
	})

	t.Run("F10_SystemAuthTestsAndPublicPathsLive", func(t *testing.T) {
		for _, mod := range []string{"system", "auth"} {
			out, err := e2eContractRunCmd(ctx, t, filepath.Join(repoRoot, "services", mod), nil, "go", "test", "-count=1", "./...")
			require.NoError(t, err, "services/%s 单测失败: %s", mod, out)
		}
		s := e2eContractNewStack(t)
		for _, pubPath := range []string{"/blade-auth/oauth/captcha", "/blade-auth/register/config"} {
			w := s.doHTTP(t, http.MethodGet, pubPath, "", "000000", "", "")
			require.Equal(t, http.StatusOK, w.Code, "契约 PUBLIC 路由 %s 应免登放行", pubPath)
			env := s.decodeEnvelope(t, w)
			require.Equal(t, float64(xerr.OK), env["code"])
		}
	})

	// -------------------------------------------------------------------------
	// F11: Docs, ADR-0005 & CI Gate Closure (10)
	// -------------------------------------------------------------------------
	t.Run("F11_ADR0005ExistsWithRequiredDecisions", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(repoRoot, "docs", "adr", "0005-proto-contract-driven-gateway-and-rpc-policy.md"))
		require.NoError(t, err, "ADR-0005 文档必须存在")
		text := string(raw)
		for _, kw := range []string{"pkg/gateway", "REALTIME_RESOLVE", "GATEWAY_DELEGATED", "custom_handler", "VO_ADAPTER", "json_naming", "503"} {
			assert.Contains(t, text, kw, "ADR-0005 应记录关键架构决策: %s", kw)
		}
	})

	t.Run("F11_GlossaryDefinesRequiredTerms", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(repoRoot, "GLOSSARY.md"))
		require.NoError(t, err)
		text := string(raw)
		for _, term := range []string{"Contract Registry", "Declarative Gateway Kernel", "Escape Hatch", "Backend Auth Mode"} {
			assert.Contains(t, text, term, "GLOSSARY.md 缺少术语定义: %s", term)
		}
	})

	t.Run("F11_EngineeringDocsSynchronized", func(t *testing.T) {
		for _, spec := range []struct {
			path string
			kws  []string
		}{
			{filepath.Join(repoRoot, "docs", "service-foundation-contract.md"), []string{"gen-gateway", "sync-rpc-policies", "gen-openapi"}},
			{filepath.Join(repoRoot, "docs", "rpc-oauth2.md"), []string{"sync-rpc-policies", "503"}},
			{filepath.Join(repoRoot, "AGENTS.md"), []string{"pkg/contract", "pkg/gateway"}},
		} {
			raw, err := os.ReadFile(spec.path)
			require.NoError(t, err)
			for _, kw := range spec.kws {
				assert.Contains(t, string(raw), kw, "%s 应同步更新包含 %s", spec.path, kw)
			}
		}
	})

	t.Run("F11_MarkdownRelativeLinksValid", func(t *testing.T) {
		linkRe := regexp.MustCompile(`\[[^\]]+\]\(([^)]+)\)`)
		docFiles := []string{
			filepath.Join(repoRoot, "docs", "adr", "0005-proto-contract-driven-gateway-and-rpc-policy.md"),
			filepath.Join(repoRoot, "GLOSSARY.md"),
			filepath.Join(repoRoot, "docs", "service-foundation-contract.md"),
			filepath.Join(repoRoot, "docs", "rpc-oauth2.md"),
			filepath.Join(repoRoot, "AGENTS.md"),
			filepath.Join(repoRoot, ".scratch", "proto-contract-gateway-foundation", "spec.md"),
		}
		for _, docPath := range docFiles {
			raw, err := os.ReadFile(docPath)
			require.NoError(t, err)
			dir := filepath.Dir(docPath)
			for _, m := range linkRe.FindAllStringSubmatch(string(raw), -1) {
				target := strings.Split(strings.TrimSpace(m[1]), "#")[0]
				if target == "" || strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") || strings.HasPrefix(target, "mailto:") {
					continue
				}
				resolved := filepath.Clean(filepath.Join(dir, target))
				_, statErr := os.Stat(resolved)
				assert.NoError(t, statErr, "文档 %s 存在失效相对链接 %s -> %s", docPath, m[1], resolved)
			}
		}
	})

	t.Run("F11_CheckScriptsIntegrateAllThreeGates", func(t *testing.T) {
		for _, scriptName := range []string{"check.ps1", "check.sh"} {
			raw, err := os.ReadFile(filepath.Join(repoRoot, "scripts", scriptName))
			require.NoError(t, err)
			text := string(raw)
			assert.Contains(t, text, "sync-rpc-policies.go", "%s 必须集成 sync-rpc-policies -check", scriptName)
			assert.Contains(t, text, "gen-gateway.go", "%s 必须集成 gen-gateway -check", scriptName)
			assert.Contains(t, text, "gen-openapi.go", "%s 必须集成 gen-openapi -check", scriptName)
		}
	})
}
