//go:build e2e_contract

// Package test 提供契约驱动网关与统一 RPC 策略底座的 Tier 2 边界与负向失败端到端测试。
package test

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-blade/api/openapi"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

type e2eContractNacosMock struct {
	mu           sync.Mutex
	content      string
	md5          string
	publishCalls int
	forceCasFail bool
}

func e2eContractNewNacosMock(initial string) *e2eContractNacosMock {
	sum := md5.Sum([]byte(initial))
	return &e2eContractNacosMock{
		content: initial,
		md5:     hex.EncodeToString(sum[:]),
	}
}

func (m *e2eContractNacosMock) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case strings.HasSuffix(p, "/auth/user/login") || strings.HasSuffix(p, "/auth/login"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"accessToken":"mock-nacos-jwt-token","tokenTtl":18000}`))
		case strings.HasSuffix(p, "/cs/config") || strings.HasSuffix(p, "/cs/configs"):
			if r.Method == http.MethodGet {
				m.mu.Lock()
				content, digest := m.content, m.md5
				m.mu.Unlock()
				if strings.HasSuffix(p, "/v1/cs/configs") {
					w.Header().Set("Content-MD5", digest)
					_, _ = w.Write([]byte(content))
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":    0,
					"message": "success",
					"data": map[string]any{
						"dataId":    "blade-rpc-security.json",
						"groupName": "BLADE_RPC",
						"content":   content,
						"md5":       digest,
					},
				})
				return
			}
			if r.Method == http.MethodPost {
				_ = r.ParseForm()
				casMD5 := r.FormValue("casMd5")
				if casMD5 == "" {
					casMD5 = r.URL.Query().Get("casMd5")
				}
				newContent := r.FormValue("content")
				m.mu.Lock()
				defer m.mu.Unlock()
				m.publishCalls++
				if m.forceCasFail || casMD5 == "" || casMD5 != m.md5 {
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"code":    20004,
						"message": "casMd5 conflict",
						"data":    false,
					})
					return
				}
				m.content = newContent
				sum := md5.Sum([]byte(newContent))
				m.md5 = hex.EncodeToString(sum[:])
				if strings.HasSuffix(p, "/v1/cs/configs") {
					_, _ = w.Write([]byte("true"))
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":    0,
					"message": "success",
					"data":    true,
				})
				return
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func e2eContractWriteTempNacosBootstrap(t *testing.T, dir, rawURL, password string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	require.NoError(t, err)
	port, err := strconv.Atoi(u.Port())
	require.NoError(t, err)
	content := fmt.Sprintf(`Nacos:
  ServerConfigs:
    - IPAddr: %s
      Port: %d
      Scheme: http
      ContextPath: /nacos
  ClientConfig:
    NamespaceID: dev-go
    TimeoutMs: 3000
    Username: nacos
    Password: %s
  Group: DEFAULT_GROUP
`, u.Hostname(), port, password)
	p := filepath.Join(dir, "nacos-bootstrap.yaml")
	require.NoError(t, os.WriteFile(p, []byte(content), 0o644))
	return p
}

// TestE2EContractTier2_BoundaryAndNegatives 验证隔离篡改门禁、Fail-Closed 与边界负向场景（>=55 用例）。
func TestE2EContractTier2_BoundaryAndNegatives(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	repoRoot := e2eContractRepoRoot(t)

	// -------------------------------------------------------------------------
	// F01: Issue 09–10 Triage Edge Cases (Boundary & Negative)
	// -------------------------------------------------------------------------
	t.Run("F01_Boundary_UserExportMaskAndTenantIsolation", func(t *testing.T) {
		s := e2eContractNewStack(t)
		require.NoError(t, s.db.Exec("INSERT INTO blade_user (id,tenant_id,account,password,name,phone,email,status,is_deleted) VALUES (1123598821738675991,'000000','exp_masked','x','脱敏用户','13812345678','masked@example.test',1,0),(1123598821738675992,'100001','other_tenant_hidden','x','异租户','13900001111','other@example.test',1,0)").Error)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		w := s.doHTTP(t, http.MethodGet, "/blade-system/user/export?mask=true", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, w.Code)
		body := w.Body.String()
		require.Contains(t, body, "1123598821738675991")
		require.NotContains(t, body, "13812345678")
		require.NotContains(t, body, "other_tenant_hidden")
	})

	t.Run("F01_Boundary_UserImportInvalidAndPartialErrors", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		for _, badCSV := range []string{"", "登录账号,用户姓名\n", "登录账号\nalice\n"} {
			w := s.doHTTP(t, http.MethodPost, "/blade-system/user/import", adminTok, "000000", "text/csv", badCSV)
			env := s.decodeEnvelope(t, w)
			require.Equal(t, false, env["success"])
		}
		partial := "登录账号,用户姓名,电子邮箱\nimport_ok_01,正常用户,ok@example.test\nadmin,重复超管,dup@example.test\n"
		w := s.doHTTP(t, http.MethodPost, "/blade-system/user/import", adminTok, "000000", "text/csv", partial)
		env := s.decodeEnvelope(t, w)
		require.Equal(t, false, env["success"])
		data := env["data"].(map[string]any)
		require.EqualValues(t, 1, data["imported"])
		require.Len(t, data["errors"], 1)
	})

	t.Run("F01_Boundary_SessionCSRFOriginMismatchRejected", func(t *testing.T) {
		s := e2eContractNewStack(t)
		wBadOrigin := s.doHTTP(t, http.MethodGet, "/blade-auth/session/csrf", "", "000000", "", "", map[string]string{"Origin": "https://evil.example.invalid"})
		env := s.decodeEnvelope(t, wBadOrigin)
		require.Equal(t, float64(xerr.Forbidden), env["code"])

		wCSRF := s.doHTTP(t, http.MethodGet, "/blade-auth/session/csrf", "", "000000", "", "", map[string]string{"Origin": s.allowedOrigin})
		require.Equal(t, http.StatusOK, wCSRF.Code)
		// 缺少 X-CSRF-Token 提交会话登录必须被拦截。
		wNoToken := s.doHTTP(t, http.MethodPost, "/blade-auth/session/login", "", "000000", "application/json", `{"account":"admin","password":"admin123"}`, map[string]string{"Origin": s.allowedOrigin})
		envNoTok := s.decodeEnvelope(t, wNoToken)
		require.Equal(t, float64(xerr.Forbidden), envNoTok["code"])
	})

	t.Run("F01_Boundary_DualCaseAuthAndOIDCInvalidInputs", func(t *testing.T) {
		s := e2eContractNewStack(t)
		for _, payload := range []string{
			`{"tenantId":"000000","account":"admin","password":"wrong","captchaKey":"bad","captchaCode":"0000"}`,
			`{"tenant_id":"000000","account":"admin","password":"wrong","captcha_key":"bad","captcha_code":"0000"}`,
		} {
			w := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/token", "", "000000", "application/json", payload)
			env := s.decodeEnvelope(t, w)
			require.Equal(t, false, env["success"])
		}
		wConsent := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/consent", "", "000000", "application/json", `{"consentChallenge":"","grantScope":["openid"]}`)
		envC := s.decodeEnvelope(t, wConsent)
		require.Equal(t, false, envC["success"])
	})

	t.Run("F01_Boundary_SystemServiceAuthAndTenantIsolation", func(t *testing.T) {
		s := e2eContractNewStack(t)
		wUnauth := s.doHTTP(t, http.MethodGet, "/blade-system/user/list", "", "000000", "", "")
		require.Equal(t, http.StatusUnauthorized, wUnauth.Code)

		// /blade-system/tenant/info 按契约声明为 authenticated，未登录访问必须返回 401。
		wTenantUnauth := s.doHTTP(t, http.MethodGet, "/blade-system/tenant/info?tenantId=000000", "", "000000", "", "")
		require.Equal(t, http.StatusUnauthorized, wTenantUnauth.Code)

		// 已认证同租户用户可读取当前租户信息，跨租户查询与无权限写操作均被拒绝。
		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")
		wTenantSame := s.doHTTP(t, http.MethodGet, "/blade-system/tenant/info?tenantId=000000", buyerTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wTenantSame.Code)
		require.Equal(t, true, s.decodeEnvelope(t, wTenantSame)["success"], wTenantSame.Body.String())

		wTenantCross := s.doHTTP(t, http.MethodGet, "/blade-system/tenant/info?tenantId=100001", buyerTok, "000000", "", "")
		if wTenantCross.Code == http.StatusOK {
			envCross := s.decodeEnvelope(t, wTenantCross)
			require.Equal(t, false, envCross["success"])
			require.Equal(t, float64(xerr.Forbidden), envCross["code"])
		} else {
			require.Equal(t, http.StatusForbidden, wTenantCross.Code)
		}

		wSave := s.doHTTP(t, http.MethodPost, "/blade-system/user/submit", buyerTok, "000000", "application/json", `{"account":"hack","name":"hack"}`)
		require.Equal(t, http.StatusForbidden, wSave.Code)
	})

	// -------------------------------------------------------------------------
	// F02: contract.proto & check-proto Negatives (Isolated Temp Workspace)
	// -------------------------------------------------------------------------
	t.Run("F02_Neg_StaleServiceProtoStubFailsCheckProto", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		deskProto := filepath.Join(tmpDir, "api", "proto", "desk", "v1", "desk.proto")
		raw, err := os.ReadFile(deskProto)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(deskProto, append(raw, []byte("\nmessage E2ETamperProbe { string note = 1; }\n")...), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check-proto.ps1")
		e2eContractAssertGenuineGateFailure(t, out, err, "篡改 .proto 未重新生成桩代码时 check-proto.ps1 必须失败", "stale")
	})

	t.Run("F02_Neg_TamperedContractPbGoFailsCheckProto", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		pbPath := filepath.Join(tmpDir, "api", "proto", "blade", "v1", "contract.pb.go")
		raw, err := os.ReadFile(pbPath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(pbPath, append(raw, []byte("\n// tampered-drift\n")...), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check-proto.ps1")
		e2eContractAssertGenuineGateFailure(t, out, err, "篡改 contract.pb.go 时 check-proto.ps1 必须失败", "stale")
	})

	t.Run("F02_Neg_MissingServiceGrpcStubFailsCheckProto", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		require.NoError(t, os.Remove(filepath.Join(tmpDir, "api", "proto", "ai", "v1", "ai_grpc.pb.go")))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check-proto.ps1")
		e2eContractAssertGenuineGateFailure(t, out, err, "删除 service 对应 _grpc.pb.go 时 check-proto.ps1 必须失败", "Missing committed gRPC generated file")
	})

	t.Run("F02_Neg_DuplicateExtensionNumberFailsProtoc", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		badProto := filepath.Join(tmpDir, "api", "proto", "blade", "v1", "dup_ext_test.proto")
		content := `syntax = "proto3";
package blade.v1;
import "google/protobuf/descriptor.proto";
import "api/proto/blade/v1/contract.proto";
extend google.protobuf.ServiceOptions {
  string duplicate_ext = 50001;
}
`
		require.NoError(t, os.WriteFile(badProto, []byte(content), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "protoc", "-I", ".", "--go_out=.", "--go_opt=paths=source_relative", "api/proto/blade/v1/dup_ext_test.proto")
		e2eContractAssertGenuineGateFailure(t, out, err, "重复扩展号 50001 必须被 protoc 拒绝", "50001")
	})

	t.Run("F02_Neg_DeletedContractPbGoFailsCheckProto", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		require.NoError(t, os.Remove(filepath.Join(tmpDir, "api", "proto", "blade", "v1", "contract.pb.go")))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check-proto.ps1")
		e2eContractAssertGenuineGateFailure(t, out, err, "缺失 contract.pb.go 时 check-proto.ps1 必须失败", "Missing committed protobuf generated file")
	})

	// -------------------------------------------------------------------------
	// F03: pkg/contract Fail-Closed Negatives (Isolated Temp Workspace)
	// -------------------------------------------------------------------------
	t.Run("F03_Neg_InvalidLogicalServiceRegexRejected", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		reportProto := filepath.Join(tmpDir, "api", "proto", "report", "v1", "report.proto")
		e2eContractReplaceRegex(t, reportProto, `(?m)(logical_service\s*:\s*")[^"]*(")`, `${1}INVALID_SVC!${2}`)
		e2eContractCompileProtoInTemp(ctx, t, tmpDir, "api/proto/report/v1/report.proto")
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/gen-openapi.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "非法 logical_service 必须触发 pkg/contract Fail-Closed 错误", "logical_service", "INVALID_SVC!")
	})

	t.Run("F03_Neg_DuplicateNormalizedHTTPPathRejected", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		reportProto := filepath.Join(tmpDir, "api", "proto", "report", "v1", "report.proto")
		raw, err := os.ReadFile(reportProto)
		require.NoError(t, err)
		removePathRe := regexp.MustCompile(`(?s)rpc\s+RemoveReport\b.*?path\s*:\s*"([^"]+)"`)
		m := removePathRe.FindStringSubmatch(string(raw))
		require.Len(t, m, 2, "report.proto 中未找到 RemoveReport 的 path 注解")
		e2eContractReplaceRegex(t, reportProto, `(?s)(rpc\s+SaveReport\b.*?path\s*:\s*")[^"]+(")`, "${1}"+m[1]+"${2}")
		e2eContractCompileProtoInTemp(ctx, t, tmpDir, "api/proto/report/v1/report.proto")
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/gen-openapi.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "重复 HTTP Method+Path 必须触发 Fail-Closed 错误", "duplicate HTTP route", "conflicts with")
	})

	t.Run("F03_Neg_QueryModeNestedMessageRejected", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		reportProto := filepath.Join(tmpDir, "api", "proto", "report", "v1", "report.proto")
		e2eContractReplaceRegex(t, reportProto, `(?m)^(\s*message\s+ListReportsRequest\s*\{)`, "message E2ENestedBad { string x = 1; }\n${1}\n  E2ENestedBad bad_nested = 99;")
		e2eContractCompileProtoInTemp(ctx, t, tmpDir, "api/proto/report/v1/report.proto")
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/gen-gateway.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "QUERY 模式嵌套消息字段必须被 Fail-Closed 拒绝", "QUERY", "non-scalar", "bad_nested")
	})

	t.Run("F03_Neg_ResponseFieldWriteOnlyForbidden", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		reportProto := filepath.Join(tmpDir, "api", "proto", "report", "v1", "report.proto")
		e2eContractReplaceRegex(t, reportProto, `(?m)^(\s*message\s+PreviewReportResponse\s*\{)`, "${1}\n  string leaked_secret = 99 [(blade.v1.field).write_only = true];")
		e2eContractCompileProtoInTemp(ctx, t, tmpDir, "api/proto/report/v1/report.proto")
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/gen-gateway.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "响应消息包含 write_only 字段必须触发 Fail-Closed 错误", "write_only")
	})

	t.Run("F03_Neg_PermissionAccessWithEmptyCodesRejected", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		reportProto := filepath.Join(tmpDir, "api", "proto", "report", "v1", "report.proto")
		e2eContractReplaceRegex(t, reportProto, `(?s)\bpermissions\s*:\s*(\[[^\]]*\]|"[^"]*")`, `permissions: []`)
		e2eContractCompileProtoInTemp(ctx, t, tmpDir, "api/proto/report/v1/report.proto")
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/sync-rpc-policies.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "PERMISSION 模式权限码为空必须触发 Fail-Closed 错误", "auth.permissions", "PERMISSION")
	})

	// -------------------------------------------------------------------------
	// F04: RPC Policy Compiler & Nacos CAS Negatives
	// -------------------------------------------------------------------------
	t.Run("F04_Neg_PoliciesJSONDriftDetectedByCheck", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		polPath := filepath.Join(tmpDir, "deploy", "rpc", "policies.json")
		rules := e2eContractReadPolicies(t, tmpDir)
		require.Greater(t, len(rules), 2)
		tampered, err := json.MarshalIndent(rules[:len(rules)-1], "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(polPath, tampered, 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/sync-rpc-policies.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "policies.json 删除规则后 -check 必须非零退出", "policies.json", "drift", "mismatch", "out of sync", "differ", "stale", "check")
	})

	t.Run("F04_Neg_LegacyPolicyConflictRejected", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		legacyPath := filepath.Join(tmpDir, "deploy", "rpc", "policies.legacy.json")
		conflict := `[{"target":"commerce","methods":["/commerce.v1.CommercePaymentService/GetPaymentSettings"],"scope":"blade.rpc.commerce.access","callers":["gateway"],"identity":"user"}]`
		require.NoError(t, os.WriteFile(legacyPath, []byte(conflict), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/sync-rpc-policies.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "policies.legacy.json 与契约冲突时必须报错拒绝", "conflict", "duplicate", "legacy", "GetPaymentSettings")
	})

	t.Run("F04_Neg_NacosCASConflictAbortsWithoutOverwrite", func(t *testing.T) {
		const initialDoc = `{"CA":"-----BEGIN CERTIFICATE-----\nSENTINEL-CA\n-----END CERTIFICATE-----","Issuer":"https://rpc-ca.internal/","Clients":{"gateway":"gw-client-secret-id"},"Policies":[{"target":"old","methods":["/old.v1.Old/*"],"scope":"blade.rpc.old","callers":["gateway"],"identity":"user"}]}`
		mock := e2eContractNewNacosMock(initialDoc)
		mock.forceCasFail = true
		srv := httptest.NewServer(mock.handler())
		defer srv.Close()

		tmpBoot := e2eContractWriteTempNacosBootstrap(t, t.TempDir(), srv.URL, "super-secret-nacos-pass")
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "run", "./scripts/sync-rpc-policies.go", "-publish-nacos", "-f", tmpBoot, "-group", "BLADE_RPC")
		require.Error(t, err, "CAS 冲突时 -publish-nacos 必须失败退出: %s", out)
		mock.mu.Lock()
		assert.GreaterOrEqual(t, mock.publishCalls, 1, "CAS 冲突测试必须真实发起 Nacos 发布请求")
		assert.Equal(t, initialDoc, mock.content, "CAS 冲突时远端配置绝不能被覆盖")
		mock.mu.Unlock()
		assert.NotContains(t, out, "super-secret-nacos-pass")
		assert.NotContains(t, out, "SENTINEL-CA")
	})

	t.Run("F04_Neg_NacosDryRunZeroWritesAndSecretRedacted", func(t *testing.T) {
		const initialDoc = `{"CA":"-----BEGIN CERTIFICATE-----\nSENTINEL-CA-PEM\n-----END CERTIFICATE-----","Issuer":"https://rpc-ca.internal/","Clients":{"gateway":"gw-secret-id-xyz"},"Policies":[]}`
		mock := e2eContractNewNacosMock(initialDoc)
		srv := httptest.NewServer(mock.handler())
		defer srv.Close()

		tmpBoot := e2eContractWriteTempNacosBootstrap(t, t.TempDir(), srv.URL, "super-secret-nacos-pass")
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "run", "./scripts/sync-rpc-policies.go", "-publish-nacos", "-f", tmpBoot, "-group", "BLADE_RPC", "-dry-run")
		require.NoError(t, err, "-dry-run 应成功返回差异摘要: %s", out)
		mock.mu.Lock()
		assert.Equal(t, 0, mock.publishCalls, "-dry-run 严禁发起写入请求")
		assert.Equal(t, initialDoc, mock.content)
		mock.mu.Unlock()
		for _, secret := range []string{"SENTINEL-CA-PEM", "gw-secret-id-xyz", "super-secret-nacos-pass"} {
			assert.NotContains(t, out, secret, "输出不得泄露凭据或证书内容")
		}
	})

	t.Run("F04_Boundary_NacosPublishPreservesNonPolicyKeysAndListsAffected", func(t *testing.T) {
		const caVal = "-----BEGIN CERTIFICATE-----\nSENTINEL-CA-KEEP\n-----END CERTIFICATE-----"
		const issuerVal = "https://rpc-ca.internal/"
		clientsVal := map[string]any{"gateway": "gw-client-keep", "commerce": "comm-client-keep"}
		initialBytes, err := json.Marshal(map[string]any{
			"CA":       caVal,
			"Issuer":   issuerVal,
			"Clients":  clientsVal,
			"Policies": []any{},
		})
		require.NoError(t, err)
		mock := e2eContractNewNacosMock(string(initialBytes))
		srv := httptest.NewServer(mock.handler())
		defer srv.Close()

		tmpBoot := e2eContractWriteTempNacosBootstrap(t, t.TempDir(), srv.URL, "super-secret-nacos-pass")
		out, err := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "run", "./scripts/sync-rpc-policies.go", "-publish-nacos", "-f", tmpBoot, "-group", "BLADE_RPC")
		require.NoError(t, err, "-publish-nacos 应成功更新 Policies: %s", out)

		mock.mu.Lock()
		assert.GreaterOrEqual(t, mock.publishCalls, 1, "-publish-nacos 必须真实发起带 casMd5 的写请求")
		var remote map[string]any
		require.NoError(t, json.Unmarshal([]byte(mock.content), &remote))
		mock.mu.Unlock()
		assert.Equal(t, caVal, remote["CA"])
		assert.Equal(t, issuerVal, remote["Issuer"])
		assert.Equal(t, clientsVal, remote["Clients"])
		policiesSlice, ok := remote["Policies"].([]any)
		require.True(t, ok)
		assert.NotEmpty(t, policiesSlice)
		assert.Contains(t, out, "gateway")
		assert.NotContains(t, out, "SENTINEL-CA-KEEP")
		assert.NotContains(t, out, "super-secret-nacos-pass")
	})

	// -------------------------------------------------------------------------
	// F05: Declarative Gateway Kernel & Codegen Negatives
	// -------------------------------------------------------------------------
	t.Run("F05_Neg_GeneratedGatewayTamperDriftDetected", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		handlerDir := filepath.Join(tmpDir, "services", "gateway", "internal", "handler")
		entries, err := os.ReadDir(handlerDir)
		require.NoError(t, err)
		var genPath string
		for _, ent := range entries {
			if strings.HasSuffix(ent.Name(), "_contract_gen.go") {
				genPath = filepath.Join(handlerDir, ent.Name())
				break
			}
		}
		require.NotEmpty(t, genPath, "必须存在生成的 *_contract_gen.go 文件")
		raw, err := os.ReadFile(genPath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(genPath, append(raw, []byte("\n// tampered-gateway-gen\n")...), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/gen-gateway.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "篡改 *_contract_gen.go 后 gen-gateway -check 必须失败", "gen-gateway", "_contract_gen.go", "drift", "mismatch", "out of sync", "differ", "stale", "check")
	})

	t.Run("F05_Neg_JSONStrictMalformedDuplicateNullCaseAliasUnknown", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		badPayloads := map[string]string{
			"unknown_field":    `{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0","extra_bad":"1"}`,
			"camel_case_alias": `{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integerYuanOnly":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0"}`,
			"duplicate_key":    `{"enabled":true,"enabled":false,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0"}`,
			"null_bool":        `{"enabled":null,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0"}`,
			"trailing_tokens":  `{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0"}{}`,
		}
		for name, body := range badPayloads {
			w := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/custom-policy/submit", adminTok, "000000", "application/json", body)
			env := s.decodeEnvelope(t, w)
			assert.Equal(t, false, env["success"], "JSON_STRICT 场景 %s 必须拒绝", name)
		}
	})

	t.Run("F05_Neg_RequiredBoolInt32AndServerInjectedRejected", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		wMissingBool := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/custom-policy/submit", adminTok, "000000", "application/json",
			`{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0"}`)
		require.Equal(t, false, s.decodeEnvelope(t, wMissingBool)["success"])

		wMissingSort := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/package/submit", adminTok, "000000", "application/json",
			`{"name":"测试档","amount_fen":"500","points":"500","enabled":true,"revision":"0"}`)
		require.Equal(t, false, s.decodeEnvelope(t, wMissingSort)["success"])

		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")
		wInjected := s.doHTTP(t, http.MethodPost, "/blade-commerce/me/recharge/checkout", buyerTok, "000000", "application/json",
			`{"package_id":"1","package_revision":"1","method":"ALIPAY","terminal":"DESKTOP","request_id":"req-injected-01","client_ip":"1.2.3.4"}`)
		require.Equal(t, false, s.decodeEnvelope(t, wInjected)["success"], "客户端提交 server_injected 字段 client_ip 必须被拒绝")
	})

	t.Run("F05_Neg_OutboundPolicyDeniedReturns503AndErrorLog", func(t *testing.T) {
		s := e2eContractNewStack(t)
		s.outboundPolicyDeny.Store(true)
		defer s.outboundPolicyDeny.Store(false)

		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		w := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/custom-policy/submit", adminTok, "000000", "application/json",
			`{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0"}`)
		env := s.decodeEnvelope(t, w)
		require.Equal(t, float64(503), env["code"], "出站策略缺失必须映射为 503，绝不能伪装为 403: %s", w.Body.String())
		require.NotContains(t, w.Body.String(), "出站内网 RPC")
		entries := s.svcCtx.ErrorRecorder.Entries()
		require.NotEmpty(t, entries)
		require.Equal(t, "rpc_outbound_policy_denied", entries[len(entries)-1].ErrorType)
	})

	t.Run("F05_Neg_MaxBodyBytesAndIdempotentHeaderKeyViolations", func(t *testing.T) {
		s := e2eContractNewStack(t)

		// 1. 先获取合法 CSRF Cookie 与令牌，再向 /blade-auth/session/login 提交超 16 KiB 请求体，确保命中 max_body_bytes 而非 CSRF 拒绝。
		wCSRF := s.doHTTP(t, http.MethodGet, "/blade-auth/session/csrf", "", "000000", "", "", map[string]string{"Origin": s.allowedOrigin})
		require.Equal(t, http.StatusOK, wCSRF.Code)
		csrfToken := s.decodeEnvelope(t, wCSRF)["data"].(map[string]any)["csrfToken"].(string)
		cookies := wCSRF.Result().Cookies()
		require.NotEmpty(t, cookies)
		csrfCookie := cookies[0].Name + "=" + cookies[0].Value

		bigBody := fmt.Sprintf(`{"account":"admin","password":"%s"}`, strings.Repeat("a", 32*1024))
		wBig := s.doHTTP(t, http.MethodPost, "/blade-auth/session/login", "", "000000", "application/json", bigBody,
			map[string]string{"Origin": s.allowedOrigin, "X-CSRF-Token": csrfToken, "Cookie": csrfCookie})
		if wBig.Code == http.StatusOK {
			envBig := s.decodeEnvelope(t, wBig)
			require.Equal(t, false, envBig["success"], "超大请求体提交至 /blade-auth/session/login 必须被拒绝: %s", wBig.Body.String())
			require.NotEqual(t, float64(xerr.Forbidden), envBig["code"], "携带有效 CSRF 后应由请求体限制或解码拒绝，而非 403 CSRF")
		}

		// 2. 非 CSRF 路由 /blade-auth/password/reset/send 的 max_body_bytes 限制也必须拦截超大请求体。
		bigResetBody := fmt.Sprintf(`{"tenantId":"000000","email":"a@example.test","captchaKey":"k","captchaCode":"1234","pad":"%s"}`, strings.Repeat("b", 32*1024))
		wResetBig := s.doHTTP(t, http.MethodPost, "/blade-auth/password/reset/send", "", "000000", "application/json", bigResetBody)
		require.True(t, wResetBig.Code != http.StatusOK || s.decodeEnvelope(t, wResetBig)["success"] == false,
			"超大请求体提交至 /blade-auth/password/reset/send 必须被拒绝: status=%d body=%s", wResetBig.Code, wResetBig.Body.String())

		// 3. HEADER_KEY 幂等头与请求体 request_id 不一致必须拒绝。
		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")
		wMismatch := s.doHTTP(t, http.MethodPost, "/blade-commerce/me/recharge/checkout", buyerTok, "000000", "application/json",
			`{"package_id":"1","package_revision":"1","method":"ALIPAY","terminal":"DESKTOP","request_id":"req-body-id-0001"}`,
			map[string]string{"Idempotency-Key": "different-header-key"})
		require.Equal(t, false, s.decodeEnvelope(t, wMismatch)["success"])
	})

	// -------------------------------------------------------------------------
	// F06: Server Contract Auth Interceptor Negatives
	// -------------------------------------------------------------------------
	t.Run("F06_Neg_PkgRPCContractAuthTestsPass", func(t *testing.T) {
		pkgDir := filepath.Join(repoRoot, "pkg")
		out, err := e2eContractRunCmd(ctx, t, pkgDir, nil, "go", "test", "-v", "-count=1", "-run", "TestContractAuth", "./rpc/...")
		require.NoError(t, err, "TestContractAuth 负向与装配测试必须通过: %s", out)
		assert.Contains(t, out, "--- PASS:")
	})

	t.Run("F06_Neg_NotifyPaymentRejectsForwardedUserMetadata", func(t *testing.T) {
		s := e2eContractNewStack(t)
		conn, err := pkgrpc.Dial(s.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		client := commercev1.NewCommercePaymentServiceClient(conn)

		md := metadata.Pairs(pkgrpc.MetadataTenantID, "000000", pkgrpc.MetadataUserID, "1001")
		_, callErr := client.NotifyPayment(metadata.NewOutgoingContext(ctx, md), &commercev1.PaymentNotificationRequest{Channel: "ALIPAY"})
		require.Error(t, callErr)
		require.Equal(t, codes.PermissionDenied, status.Code(callErr))
	})

	t.Run("F06_Neg_CommerceRejectsCrossTenantOrInvalidUserID", func(t *testing.T) {
		s := e2eContractNewStack(t)
		// 直接使用 grpc.NewClient 构造裸连接，避免 ClientUnaryInterceptor 自动追加默认租户 metadata 导致双值报错。
		conn, err := grpc.NewClient(s.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		client := commercev1.NewCommerceServiceClient(conn)

		// 跨租户被拒
		wrongTenant := metadata.NewOutgoingContext(ctx, metadata.Pairs(pkgrpc.MetadataTenantID, "100001", pkgrpc.MetadataUserID, "1001"))
		_, errWrong := client.ListCategories(wrongTenant, &commercev1.Empty{})
		require.Equal(t, codes.PermissionDenied, status.Code(errWrong))

		// 无用户 ID 或非正整数被拒
		noUser := metadata.NewOutgoingContext(ctx, metadata.Pairs(pkgrpc.MetadataTenantID, "000000", pkgrpc.MetadataUserID, "0"))
		_, errNoUser := client.ListCategories(noUser, &commercev1.Empty{})
		require.Contains(t, []codes.Code{codes.Unauthenticated, codes.PermissionDenied}, status.Code(errNoUser))
	})

	t.Run("F06_Neg_RealtimeResolveRejectsRevokedPermissionAndInvalidTarget", func(t *testing.T) {
		s := e2eContractNewStack(t)
		// 使用非超管角色 operator (role_id=13) 验证真实 RBAC 菜单撤销与目标用户校验。
		operatorTok := s.mintToken(t, "000000", 1004, "13", "operator", "operator")
		wOk := s.doHTTP(t, http.MethodGet, "/blade-commerce/category/list", operatorTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wOk.Code)
		require.Equal(t, true, s.decodeEnvelope(t, wOk)["success"])

		// 1. target_user_field 指向不存在或异租户目标用户（2001 属于 100001）时，REALTIME_RESOLVE 必须拒绝。
		wBadTarget := s.doHTTP(t, http.MethodPost, "/blade-commerce/asset/adjust", operatorTok, "000000", "application/json",
			`{"owner_id":"2001","asset_type":"POINTS","delta":"10","reason":"invalid target user","request_id":"e2e-invalid-target-01"}`)
		require.True(t, wBadTarget.Code != http.StatusOK || s.decodeEnvelope(t, wBadTarget)["success"] == false,
			"非法 target_user_field 必须被 REALTIME_RESOLVE 拒绝: status=%d body=%s", wBadTarget.Code, wBadTarget.Body.String())

		// 2. 停用数据库中的 commerce:catalog:view 菜单，REALTIME_RESOLVE 必须立即拒绝（即使网关缓存尚未失效）。
		require.NoError(t, s.db.Exec("UPDATE blade_menu SET status = 0 WHERE action = 'commerce:catalog:view'").Error)
		wRevoked := s.doHTTP(t, http.MethodGet, "/blade-commerce/category/list", operatorTok, "000000", "", "")
		require.True(t, wRevoked.Code != http.StatusOK || s.decodeEnvelope(t, wRevoked)["success"] == false,
			"REALTIME_RESOLVE 在菜单停用后必须拒绝访问: status=%d body=%s", wRevoked.Code, wRevoked.Body.String())
	})

	t.Run("F06_Boundary_StandardGRPCHealthCheckBypassesAuth", func(t *testing.T) {
		s := e2eContractNewStack(t)
		conn, err := pkgrpc.Dial(s.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		hc := healthv1.NewHealthClient(conn)
		_, err = hc.Check(ctx, &healthv1.HealthCheckRequest{})
		require.NotEqual(t, codes.PermissionDenied, status.Code(err))
		require.NotEqual(t, codes.Unauthenticated, status.Code(err))
	})

	// -------------------------------------------------------------------------
	// F07: OpenAPI Generator Negatives
	// -------------------------------------------------------------------------
	t.Run("F07_Neg_OpenAPIYamlTamperDriftDetected", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		oaPath := filepath.Join(tmpDir, "api", "openapi", "openapi.yaml")
		raw, err := os.ReadFile(oaPath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(oaPath, append(raw, []byte("\n# tampered-openapi\n")...), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/gen-openapi.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "篡改 openapi.yaml 后 gen-openapi -check 必须失败", "gen-openapi", "openapi.yaml", "drift", "mismatch", "out of sync", "differ", "stale", "check")
	})

	t.Run("F07_Neg_LegacyOpenAPIConflictRejected", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		legacyPath := filepath.Join(tmpDir, "api", "openapi", "legacy.yaml")
		conflict := `paths:
  /blade-commerce/category/list:
    get:
      responses:
        "200":
          description: conflict
`
		require.NoError(t, os.WriteFile(legacyPath, []byte(conflict), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "go", "run", "./scripts/gen-openapi.go", "-check")
		e2eContractAssertGenuineGateFailure(t, out, err, "legacy.yaml 与契约路径冲突时必须报错", "conflict", "duplicate", "legacy", "/blade-commerce/category/list")
	})

	t.Run("F07_Neg_OpenAPIXRpcPointsToValidProtoMethodsOnly", func(t *testing.T) {
		var doc struct {
			Paths map[string]map[string]map[string]any `yaml:"paths"`
		}
		require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
		validMethods := e2eContractAllProtoMethods()
		for path, item := range doc.Paths {
			for method, op := range item {
				if xrpc, ok := op["x-rpc"].(string); ok && xrpc != "" {
					require.True(t, validMethods[xrpc], "OpenAPI %s %s 的 x-rpc 指向不存在方法: %s", method, path, xrpc)
				}
			}
		}
	})

	t.Run("F07_Neg_PublicEndpointsHaveEmptySecurityAndNoPermissions", func(t *testing.T) {
		var doc struct {
			Paths map[string]map[string]map[string]any `yaml:"paths"`
		}
		require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
		for path, item := range doc.Paths {
			for method, op := range item {
				if op["x-access"] == "public" {
					sec, ok := op["security"].([]any)
					require.True(t, ok, "public 路由 %s %s security 必须为数组", method, path)
					require.Empty(t, sec, "public 路由 %s %s security 必须为空数组 []", method, path)
					require.Empty(t, op["x-permissions"], "public 路由 %s %s 不得含 x-permissions", method, path)
				}
			}
		}
	})

	t.Run("F07_Neg_ProtectedEndpointsRequireSecurityAndPermissions", func(t *testing.T) {
		var doc struct {
			Security []any                                `yaml:"security"`
			Paths    map[string]map[string]map[string]any `yaml:"paths"`
		}
		require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
		for path, item := range doc.Paths {
			for method, op := range item {
				acc, _ := op["x-access"].(string)
				if acc == "authenticated" || acc == "permission" {
					if secRaw, hasSec := op["security"]; hasSec {
						sec, ok := secRaw.([]any)
						require.True(t, ok && len(sec) > 0, "受保护路由 %s %s 的操作级 security 不得为空", method, path)
					} else {
						require.NotEmpty(t, doc.Security, "受保护路由 %s %s 未声明操作级 security 且全局 security 为空", method, path)
					}
				}
				if acc == "permission" {
					require.NotEmpty(t, op["x-permissions"], "permission 路由 %s %s 必须声明 x-permissions", method, path)
				}
			}
		}
	})

	// -------------------------------------------------------------------------
	// F08: Pilot Domain Migration (Commerce + Payment) Negatives
	// -------------------------------------------------------------------------
	t.Run("F08_Neg_PaymentWriteOnlyCredentialsNeverLeakedInResponseOrAudit", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		const secretVal = "never-leak-epay-secret-999"
		w := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/merchant/submit", adminTok, "000000", "application/json",
			`{"channel":"EPAY","merchant_ref":"m-epay","name":"易支付","enabled":true,"revision":"0","gateway_url":"https://pay.example.test","credential_fields":{"merchant_key":"`+secretVal+`"}}`)
		require.Equal(t, http.StatusOK, w.Code)
		require.NotContains(t, w.Body.String(), secretVal)
		require.NotContains(t, w.Body.String(), "credential_fields")

		const v2PrivSecret = "never-leak-epay-v2-private-key-999"
		const v2PubSecret = "never-leak-epay-v2-public-key-999"
		wV2 := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/merchant/submit", adminTok, "000000", "application/json",
			`{"channel":"EPAY_V2","merchant_ref":"m-epay-v2","name":"易支付V2","enabled":true,"revision":"0","gateway_url":"https://v2.example.test","allow_refund":true,"allow_user_refund":true,"credential_fields":{"private_key":"`+v2PrivSecret+`","public_key":"`+v2PubSecret+`"}}`)
		require.Equal(t, http.StatusOK, wV2.Code)
		require.Contains(t, wV2.Body.String(), `"channel":"EPAY_V2"`)
		require.Contains(t, wV2.Body.String(), `"credential_configured":true`)
		require.NotContains(t, wV2.Body.String(), v2PrivSecret)
		require.NotContains(t, wV2.Body.String(), v2PubSecret)
		require.NotContains(t, wV2.Body.String(), "credential_fields")

		for _, entry := range s.svcCtx.AuditRecorder.Entries() {
			require.NotContains(t, entry.RequestBody, secretVal)
			require.NotContains(t, entry.RequestBody, v2PrivSecret)
			require.NotContains(t, entry.RequestBody, v2PubSecret)
		}
	})

	t.Run("F08_Neg_PaymentMissingRequiredBoolsRejected", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		wToggle := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/settings", adminTok, "000000", "application/json", `{"revision":"0"}`)
		require.Equal(t, false, s.decodeEnvelope(t, wToggle)["success"])
		wPkg := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/package/submit", adminTok, "000000", "application/json",
			`{"name":"缺开关","amount_fen":"100","points":"100","sort":1,"revision":"0"}`)
		require.Equal(t, false, s.decodeEnvelope(t, wPkg)["success"])
	})

	t.Run("F08_Neg_PaymentExactPermissionEnforced", func(t *testing.T) {
		s := e2eContractNewStack(t)
		// viewer 角色只有 commerce:payment:settings:view，没有 edit 权限。
		viewerTok := s.mintToken(t, "000000", 1003, "12", "viewer", "viewer")
		w := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/custom-policy/submit", viewerTok, "000000", "application/json",
			`{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0"}`)
		require.Equal(t, http.StatusForbidden, w.Code)
	})

	t.Run("F08_Neg_PaymentNotifyRejectsInvalidChannelMerchantOrGetNonEpay", func(t *testing.T) {
		s := e2eContractNewStack(t)
		for _, ch := range []string{"ALIPAY", "WECHAT", "ALLINPAY"} {
			wGet := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/notify/"+ch+"/1001?foo=bar", "", "", "", "")
			require.Equal(t, http.StatusNotFound, wGet.Code, "渠道 %s 的 GET 通知必须返回 404", ch)
		}

		for _, badChan := range []string{"UNKNOWN", "EPAY_V3"} {
			wBadChan := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/notify/"+badChan+"/1001", "", "", "application/json", `{}`)
			if wBadChan.Code == http.StatusOK {
				env := s.decodeEnvelope(t, wBadChan)
				require.Equal(t, false, env["success"])
				require.Contains(t, []any{float64(http.StatusNotFound), float64(http.StatusUnauthorized)}, env["code"])
			} else {
				require.Contains(t, []int{http.StatusNotFound, http.StatusUnauthorized}, wBadChan.Code)
			}
		}

		wZeroMerchant := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/notify/ALIPAY/0", "", "", "application/json", `{}`)
		if wZeroMerchant.Code == http.StatusOK {
			env := s.decodeEnvelope(t, wZeroMerchant)
			require.Equal(t, false, env["success"])
			require.Contains(t, []any{float64(http.StatusBadRequest), float64(http.StatusUnauthorized)}, env["code"])
		} else {
			require.Contains(t, []int{http.StatusBadRequest, http.StatusUnauthorized}, wZeroMerchant.Code)
		}
	})

	t.Run("F08_Neg_ResolveManualRefundAuthAndStrictJSON", func(t *testing.T) {
		s := e2eContractNewStack(t)
		const path = "/blade-commerce/payment/refund/manual-resolve"
		const validBody = `{"id":"9007199254745101","revision":"1","outcome":"CONFIRMED_SUCCEEDED","note":"人工核实已退款"}`

		// 未登录 -> 401；无 commerce:payment:refund 精确权限的 viewer/buyer -> 403。
		require.Equal(t, http.StatusUnauthorized, s.doHTTP(t, http.MethodPost, path, "", "000000", "application/json", validBody).Code)
		viewerTok := s.mintToken(t, "000000", 1003, "12", "viewer", "viewer")
		require.Equal(t, http.StatusForbidden, s.doHTTP(t, http.MethodPost, path, viewerTok, "000000", "application/json", validBody).Code)
		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")
		require.Equal(t, http.StatusForbidden, s.doHTTP(t, http.MethodPost, path, buyerTok, "000000", "application/json", validBody).Code)

		// 超管提交非法 JSON_STRICT 载荷（缺必填、未知字段、数值 ID）必须在网关层被拒绝。
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		for _, bad := range []string{
			`{"id":"9007199254745101","revision":"1","outcome":"CONFIRMED_SUCCEEDED"}`,
			`{"id":9007199254745101,"revision":"1","outcome":"CONFIRMED_SUCCEEDED","note":"num"}`,
			`{"id":"9007199254745101","revision":"1","outcome":"CONFIRMED_SUCCEEDED","note":"x","extra":"bad"}`,
		} {
			w := s.doHTTP(t, http.MethodPost, path, adminTok, "000000", "application/json", bad)
			require.Equal(t, false, s.decodeEnvelope(t, w)["success"], "ResolveManualRefund 非法 JSON 必须拒绝: %s", bad)
		}
	})

	t.Run("F08_Neg_CustomCheckoutMixingPackageIDRejected", func(t *testing.T) {
		s := e2eContractNewStack(t)
		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")
		w := s.doHTTP(t, http.MethodPost, "/blade-commerce/me/recharge/checkout", buyerTok, "000000", "application/json",
			`{"pricing_mode":"CUSTOM","package_id":"12","amount_fen":"5000","policy_revision":"0","expected_points":"5000","method":"ALIPAY","terminal":"DESKTOP","request_id":"mix-bad-req-0001"}`)
		require.Equal(t, false, s.decodeEnvelope(t, w)["success"])
	})

	// -------------------------------------------------------------------------
	// F09: Standard Domains Rollout Negatives
	// -------------------------------------------------------------------------
	t.Run("F09_Neg_FulfillmentRejectsGatewayCallerDirectly", func(t *testing.T) {
		s := e2eContractNewStack(t)
		conn, err := pkgrpc.Dial(s.fulfillmentAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		client := fulfillmentv1.NewFulfillmentServiceClient(conn)
		gwTok := s.machineIssuer.SignToken(t, "gateway", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope("000000"))
		gwCtx := rpctest.WithMachineBearerToken(tenant.WithTenant(ctx, "000000"), gwTok)
		_, callErr := client.SubmitFulfillment(gwCtx, &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "f1"})
		require.Error(t, callErr)
		require.Equal(t, codes.PermissionDenied, status.Code(callErr))
	})

	t.Run("F09_Neg_VPNCamelCaseRejectsSnakeCaseField", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		w := s.doHTTP(t, http.MethodPost, "/blade-vpn/subscriptions/grant", adminTok, "000000", "application/json",
			`{"request_id":"vpn-snake-000001","owner_user_id":"1002","version_id":"1","panel_id":"1"}`)
		require.Equal(t, false, s.decodeEnvelope(t, w)["success"], "CAMEL_CASE 域应拒绝 snake_case 请求键")
	})

	t.Run("F09_Neg_ResourceAttachContentRejectsAnonymousUnsigned", func(t *testing.T) {
		s := e2eContractNewStack(t)
		w := s.doHTTP(t, http.MethodGet, "/blade-resource/attach/content?key=000000/20261203/missing.png", "", "000000", "", "")
		if w.Code == http.StatusOK {
			env := s.decodeEnvelope(t, w)
			require.Equal(t, float64(xerr.Unauthorized), env["code"], "匿名无签名读取附件必须返回 401 业务码: %s", w.Body.String())
			require.Equal(t, false, env["success"])
		} else {
			require.Equal(t, http.StatusUnauthorized, w.Code, "匿名无签名读取附件必须被拒绝: %s", w.Body.String())
		}
	})

	t.Run("F09_Neg_DeskSSEStreamRejectsUnauthenticated", func(t *testing.T) {
		s := e2eContractNewStack(t)
		w := s.doHTTP(t, http.MethodGet, "/blade-desk/notice/stream", "", "000000", "", "")
		require.Equal(t, http.StatusUnauthorized, w.Code)
	})

	t.Run("F09_Neg_SettingsStaleVersionConflictRejected", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		// 先成功更新至 version=1，再以过期 expectedVersion=0 提交必须冲突拒绝。
		w1 := s.doHTTP(t, http.MethodPost, "/blade-vpn/settings/item", adminTok, "000000", "application/json",
			`{"key":"vpn.subscription.self_link_enabled","enabled":false,"expectedVersion":0}`)
		require.Equal(t, true, s.decodeEnvelope(t, w1)["success"], w1.Body.String())

		w2 := s.doHTTP(t, http.MethodPost, "/blade-vpn/settings/item", adminTok, "000000", "application/json",
			`{"key":"vpn.subscription.self_link_enabled","enabled":true,"expectedVersion":0}`)
		env2 := s.decodeEnvelope(t, w2)
		require.Equal(t, false, env2["success"])
		require.Equal(t, float64(xerr.SettingsConflict), env2["code"])
	})

	// -------------------------------------------------------------------------
	// F10: System & Auth Migration + Cleanup Negatives
	// -------------------------------------------------------------------------
	t.Run("F10_Neg_CrossTenantHeaderSpoofingBlocked", func(t *testing.T) {
		s := e2eContractNewStack(t)
		tenantATok := s.mintToken(t, "100001", 2001, "20", "administrator", "tenant_a")
		w := s.doHTTP(t, http.MethodGet, "/blade-system/user/info", tenantATok, "000000", "", "")
		env := s.decodeEnvelope(t, w)
		require.Equal(t, false, env["success"])
		require.Equal(t, float64(xerr.Forbidden), env["code"])
	})

	t.Run("F10_Neg_RevokedTokenRejectedImmediately", func(t *testing.T) {
		s := e2eContractNewStack(t)
		tok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		require.NoError(t, jwt.RevokeToken(ctx, tok, time.Minute))
		w := s.doHTTP(t, http.MethodGet, "/blade-system/user/info", tok, "000000", "", "")
		require.Equal(t, http.StatusUnauthorized, w.Code)
	})

	t.Run("F10_Neg_AuthManagementEndpointsRejectUnauthAndUnprivileged", func(t *testing.T) {
		s := e2eContractNewStack(t)
		wUnauth := s.doHTTP(t, http.MethodGet, "/blade-auth/client/list", "", "000000", "", "")
		require.Equal(t, http.StatusUnauthorized, wUnauth.Code)

		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")
		wForbidden := s.doHTTP(t, http.MethodGet, "/blade-auth/client/list", buyerTok, "000000", "", "")
		require.Equal(t, http.StatusForbidden, wForbidden.Code)
	})

	t.Run("F10_Neg_SystemInvalidIDListRejectedWithoutPartialWrite", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		for _, bad := range []struct{ query, body string }{
			{"", `{"ids":[]}`},
			{"", `{"ids":[-1]}`},
			{"", `{"ids":["9223372036854775808"]}`},
			{"?ids=1,bad", ""},
		} {
			w := s.doHTTP(t, http.MethodPost, "/blade-system/user/remove"+bad.query, adminTok, "000000", "application/json", bad.body)
			env := s.decodeEnvelope(t, w)
			require.Equal(t, false, env["success"])
			require.Equal(t, float64(xerr.RequestParamError), env["code"])
		}
	})

	t.Run("F10_Neg_NoLegacyFilesOrBusinessWhitelistRemain", func(t *testing.T) {
		for _, p := range []string{
			filepath.Join(repoRoot, "deploy", "rpc", "policies.legacy.json"),
			filepath.Join(repoRoot, "api", "openapi", "legacy.yaml"),
		} {
			_, err := os.Stat(p)
			require.True(t, os.IsNotExist(err), "遗留文件 %s 不得存在", p)
		}
		authRaw, err := os.ReadFile(filepath.Join(repoRoot, "services", "gateway", "internal", "middleware", "auth.go"))
		require.NoError(t, err)
		assert.NotContains(t, string(authRaw), `"/blade-auth/session/csrf"`)
		assert.NotContains(t, string(authRaw), `"/blade-resource/attach/content"`)
	})

	// -------------------------------------------------------------------------
	// F11: Docs, ADR-0005 & CI Gate Negatives
	// -------------------------------------------------------------------------
	t.Run("F11_Neg_CheckPS1FailsOnTamperedPoliciesInTemp", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		polPath := filepath.Join(tmpDir, "deploy", "rpc", "policies.json")
		require.NoError(t, os.WriteFile(polPath, []byte(`[]`), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, []string{"BLADE_E2E_SKIP_CHECK_PS1=1"}, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check.ps1", "-Target", "all")
		e2eContractAssertGenuineGateFailure(t, out, err, "policies.json 被篡改时 check.ps1 必须非零阻断", "policies.json", "sync-rpc-policies", "drift", "mismatch", "out of sync", "differ", "stale", "check")
	})

	t.Run("F11_Neg_CheckPS1FailsOnTamperedGatewayGenInTemp", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		handlerDir := filepath.Join(tmpDir, "services", "gateway", "internal", "handler")
		entries, err := os.ReadDir(handlerDir)
		require.NoError(t, err)
		var target string
		for _, ent := range entries {
			if strings.HasSuffix(ent.Name(), "_contract_gen.go") {
				target = filepath.Join(handlerDir, ent.Name())
				break
			}
		}
		require.NotEmpty(t, target, "应存在 *_contract_gen.go")
		raw, err := os.ReadFile(target)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(target, append(raw, []byte("\n// ci-tamper-probe\n")...), 0o644))
		// 先用 gofmt 格式化篡改文件，确保 check.ps1 不会在前置 gofmt 检查提前退出，而是真正触发 gen-gateway -check。
		fmtOut, fmtErr := e2eContractRunCmd(ctx, t, tmpDir, nil, "gofmt", "-w", target)
		require.NoError(t, fmtErr, "gofmt -w 失败: %s", fmtOut)
		out, err := e2eContractRunCmd(ctx, t, tmpDir, []string{"BLADE_E2E_SKIP_CHECK_PS1=1"}, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check.ps1", "-Target", "all")
		e2eContractAssertGenuineGateFailure(t, out, err, "*_contract_gen.go 被篡改时 check.ps1 必须非零阻断", "gen-gateway", "_contract_gen.go", "drift", "mismatch", "out of sync", "differ", "stale", "check")
	})

	t.Run("F11_Neg_CheckPS1FailsOnTamperedOpenAPIInTemp", func(t *testing.T) {
		tmpDir := e2eContractCopyRepoToTemp(t)
		oaPath := filepath.Join(tmpDir, "api", "openapi", "openapi.yaml")
		raw, err := os.ReadFile(oaPath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(oaPath, append(raw, []byte("\n# ci-openapi-tamper\n")...), 0o644))
		out, err := e2eContractRunCmd(ctx, t, tmpDir, []string{"BLADE_E2E_SKIP_CHECK_PS1=1"}, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check.ps1", "-Target", "all")
		e2eContractAssertGenuineGateFailure(t, out, err, "openapi.yaml 被篡改时 check.ps1 必须非零阻断", "gen-openapi", "openapi.yaml", "drift", "mismatch", "out of sync", "differ", "stale", "check")
	})

	t.Run("F11_Neg_NoExternalProtocPluginsIntroduced", func(t *testing.T) {
		bufCLIRe := regexp.MustCompile(`(?m)(^|[^A-Za-z0-9_])buf(\s+|$)`)
		for _, scriptName := range []string{"gen_proto.ps1", "gen_proto.sh", "check-proto.ps1", "check-proto.sh"} {
			raw, err := os.ReadFile(filepath.Join(repoRoot, "scripts", scriptName))
			require.NoError(t, err)
			text := string(raw)
			for _, forbidden := range []string{"grpc-gateway", "openapiv2", "protoc-gen-validate"} {
				assert.NotContains(t, text, forbidden, "%s 严禁引入外部 protoc 插件: %s", scriptName, forbidden)
			}
			assert.False(t, bufCLIRe.MatchString(text), "%s 严禁引入外部 protoc 工具: buf", scriptName)
		}
	})

	t.Run("F11_Neg_NoRuntimeRPCPolicyWatcherInPkgRPC", func(t *testing.T) {
		entries, err := os.ReadDir(filepath.Join(repoRoot, "pkg", "rpc"))
		require.NoError(t, err)
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") || strings.HasSuffix(ent.Name(), "_test.go") {
				continue
			}
			raw, readErr := os.ReadFile(filepath.Join(repoRoot, "pkg", "rpc", ent.Name()))
			require.NoError(t, readErr)
			assert.NotContains(t, string(raw), "ListenConfig", "pkg/rpc/%s 严禁引入运行时策略监听热重载", ent.Name())
		}
	})
}
