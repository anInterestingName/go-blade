//go:build e2e_contract

// Package test 提供契约驱动网关与统一 RPC 策略底座的跨层级不透明盒端到端测试基础设施。
package test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	bladev1 "github.com/go-blade/api/proto/blade/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	pkgjwt "github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	aitestkit "github.com/go-blade/services/ai/testkit"
	authtestkit "github.com/go-blade/services/auth/testkit"
	commercetestkit "github.com/go-blade/services/commerce/testkit"
	desktestkit "github.com/go-blade/services/desk/testkit"
	gwcfg "github.com/go-blade/services/gateway/internal/config"
	gwhandler "github.com/go-blade/services/gateway/internal/handler"
	gwsvc "github.com/go-blade/services/gateway/internal/svc"
	resourcetestkit "github.com/go-blade/services/resource/testkit"
	systestkit "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/rest"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type e2eContractProtoInventory struct {
	RelPath        string
	Package        string
	Service        string
	ExpectedRPCs   int
	LogicalService string
	GatewayExposed bool
	BackendAuth    string
	JSONNaming     string
	Descriptor     protoreflect.FileDescriptor
}

func e2eContractExpectedServices() []e2eContractProtoInventory {
	return []e2eContractProtoInventory{
		{
			RelPath: "api/proto/commerce/v1/payment.proto", Package: "commerce.v1",
			Service: "CommercePaymentService", ExpectedRPCs: 26, LogicalService: "commerce",
			GatewayExposed: true, BackendAuth: "REALTIME_RESOLVE", JSONNaming: "SNAKE_CASE",
			Descriptor: commercev1.File_api_proto_commerce_v1_payment_proto,
		},
		{
			RelPath: "api/proto/commerce/v1/promo.proto", Package: "commerce.v1",
			Service: "CommercePromoService", ExpectedRPCs: 12, LogicalService: "commerce",
			GatewayExposed: true, BackendAuth: "REALTIME_RESOLVE", JSONNaming: "SNAKE_CASE",
			Descriptor: commercev1.File_api_proto_commerce_v1_promo_proto,
		},
		{
			RelPath: "api/proto/commerce/v1/commerce.proto", Package: "commerce.v1",
			Service: "CommerceService", ExpectedRPCs: 50, LogicalService: "commerce",
			GatewayExposed: true, BackendAuth: "REALTIME_RESOLVE", JSONNaming: "SNAKE_CASE",
			Descriptor: commercev1.File_api_proto_commerce_v1_commerce_proto,
		},
		{
			RelPath: "api/proto/vpn/v1/vpn.proto", Package: "vpn.v1",
			Service: "VPNService", ExpectedRPCs: 29, LogicalService: "vpn",
			GatewayExposed: true, BackendAuth: "REALTIME_RESOLVE", JSONNaming: "CAMEL_CASE",
			Descriptor: vpnv1.File_api_proto_vpn_v1_vpn_proto,
		},
		{
			RelPath: "api/proto/fulfillment/v1/fulfillment.proto", Package: "fulfillment.v1",
			Service: "FulfillmentService", ExpectedRPCs: 5, LogicalService: "vpn",
			GatewayExposed: false, BackendAuth: "GATEWAY_DELEGATED", JSONNaming: "",
			Descriptor: fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
		},
		{
			RelPath: "api/proto/ai/v1/ai.proto", Package: "ai.v1",
			Service: "AIService", ExpectedRPCs: 13, LogicalService: "ai",
			GatewayExposed: true, BackendAuth: "GATEWAY_DELEGATED", JSONNaming: "CAMEL_CASE",
			Descriptor: aiv1.File_api_proto_ai_v1_ai_proto,
		},
		{
			RelPath: "api/proto/desk/v1/desk.proto", Package: "desk.v1",
			Service: "DeskService", ExpectedRPCs: 11, LogicalService: "desk",
			GatewayExposed: true, BackendAuth: "GATEWAY_DELEGATED", JSONNaming: "SNAKE_CASE",
			Descriptor: deskv1.File_api_proto_desk_v1_desk_proto,
		},
		{
			RelPath: "api/proto/report/v1/report.proto", Package: "report.v1",
			Service: "ReportService", ExpectedRPCs: 6, LogicalService: "desk",
			GatewayExposed: true, BackendAuth: "GATEWAY_DELEGATED", JSONNaming: "CAMEL_CASE",
			Descriptor: reportv1.File_api_proto_report_v1_report_proto,
		},
		{
			RelPath: "api/proto/settings/v1/settings.proto", Package: "settings.v1",
			Service: "SettingsService", ExpectedRPCs: 3, LogicalService: "system",
			GatewayExposed: true, BackendAuth: "GATEWAY_DELEGATED", JSONNaming: "CAMEL_CASE",
			Descriptor: settingsv1.File_api_proto_settings_v1_settings_proto,
		},
		{
			RelPath: "api/proto/resource/v1/resource.proto", Package: "resource.v1",
			Service: "ResourceService", ExpectedRPCs: 15, LogicalService: "resource",
			GatewayExposed: true, BackendAuth: "GATEWAY_DELEGATED", JSONNaming: "SNAKE_CASE",
			Descriptor: resourcev1.File_api_proto_resource_v1_resource_proto,
		},
		{
			RelPath: "api/proto/system/v1/system.proto", Package: "system.v1",
			Service: "SystemService", ExpectedRPCs: 72, LogicalService: "system",
			GatewayExposed: true, BackendAuth: "GATEWAY_DELEGATED", JSONNaming: "CAMEL_CASE",
			Descriptor: systemv1.File_api_proto_system_v1_system_proto,
		},
		{
			RelPath: "api/proto/auth/v1/auth.proto", Package: "auth.v1",
			Service: "AuthService", ExpectedRPCs: 29, LogicalService: "auth",
			GatewayExposed: true, BackendAuth: "GATEWAY_DELEGATED", JSONNaming: "SNAKE_CASE",
			Descriptor: authv1.File_api_proto_auth_v1_auth_proto,
		},
	}
}

func e2eContractRepoRoot(t *testing.T) string {
	t.Helper()
	abs, err := filepath.Abs(filepath.Join("..", "..", ".."))
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(abs, "go.work"))
	require.NoError(t, err, "仓库根目录应包含 go.work: %s", abs)
	return abs
}

func e2eContractSaberRoot(t *testing.T) string {
	t.Helper()
	repoRoot := e2eContractRepoRoot(t)
	saberRoot := filepath.Clean(filepath.Join(repoRoot, "..", "Saber"))
	_, err := os.Stat(filepath.Join(saberRoot, "package.json"))
	require.NoError(t, err, "Saber 前端仓库应存在于 %s", saberRoot)
	return saberRoot
}

func e2eContractPowerShellExe() string {
	if p, err := exec.LookPath("pwsh"); err == nil && p != "" {
		return p
	}
	return "powershell"
}

func e2eContractRunCmd(ctx context.Context, t *testing.T, dir string, extraEnv []string, name string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func e2eContractCopyRepoToTemp(t *testing.T) string {
	t.Helper()
	srcRoot := e2eContractRepoRoot(t)
	dstRoot := t.TempDir()

	topFiles := []string{"go.work", "go.work.sum", "AGENTS.md", "GLOSSARY.md"}
	for _, name := range topFiles {
		srcPath := filepath.Join(srcRoot, name)
		data, err := os.ReadFile(srcPath)
		if err != nil {
			continue
		}
		require.NoError(t, os.WriteFile(filepath.Join(dstRoot, name), data, 0o644))
	}

	topDirs := []string{"api", "pkg", "deploy", "docs", "scripts", "services"}
	for _, dirName := range topDirs {
		srcDir := filepath.Join(srcRoot, dirName)
		if _, err := os.Stat(srcDir); err != nil {
			continue
		}
		err := filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(srcRoot, path)
			if err != nil {
				return err
			}
			base := d.Name()
			if d.IsDir() {
				switch base {
				case ".git", "node_modules", "dist", ".scratch", ".dsh", ".playwright-cli", ".idea":
					return filepath.SkipDir
				}
				return os.MkdirAll(filepath.Join(dstRoot, rel), 0o755)
			}
			ext := strings.ToLower(filepath.Ext(base))
			if ext == ".exe" || ext == ".test" || ext == ".db" || base == "debug.log" {
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(dstRoot, rel), raw, 0o644)
		})
		require.NoError(t, err)
	}
	return dstRoot
}

func e2eContractReplaceRegex(t *testing.T, filePath, pattern, repl string) {
	t.Helper()
	raw, err := os.ReadFile(filePath)
	require.NoError(t, err)
	re := regexp.MustCompile(pattern)
	content := string(raw)
	require.True(t, re.MatchString(content), "文件 %s 未匹配正则: %s", filePath, pattern)
	updated := re.ReplaceAllString(content, repl)
	require.NotEqual(t, content, updated, "文件 %s 正则替换未产生变更: %s", filePath, pattern)
	require.NoError(t, os.WriteFile(filePath, []byte(updated), 0o644))
}

func e2eContractHasExtension(opts protoreflect.ProtoMessage, wantNum protowire.Number, wantFullName string) bool {
	if opts == nil {
		return false
	}
	var found bool
	opts.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if fd.IsExtension() && (fd.Number() == wantNum || string(fd.FullName()) == wantFullName) {
			found = true
			return false
		}
		return true
	})
	if found {
		return true
	}
	raw := opts.ProtoReflect().GetUnknown()
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			break
		}
		raw = raw[n:]
		if num == wantNum {
			return true
		}
		m := protowire.ConsumeFieldValue(num, typ, raw)
		if m < 0 {
			break
		}
		raw = raw[m:]
	}
	return false
}

var e2eContractExtensionTypes = func() *protoregistry.Types {
	t := new(protoregistry.Types)
	_ = t.RegisterExtension(bladev1.E_Service)
	_ = t.RegisterExtension(bladev1.E_Method)
	_ = t.RegisterExtension(bladev1.E_Field)
	return t
}()

func e2eContractMethodOptions(md protoreflect.MethodDescriptor) *bladev1.MethodOptions {
	if md == nil {
		return nil
	}
	opts := md.Options()
	if opts == nil || !opts.ProtoReflect().IsValid() {
		return nil
	}
	if proto.HasExtension(opts, bladev1.E_Method) {
		val, _ := proto.GetExtension(opts, bladev1.E_Method).(*bladev1.MethodOptions)
		return val
	}
	if len(opts.ProtoReflect().GetUnknown()) == 0 {
		return nil
	}
	cloned := proto.Clone(opts)
	raw, err := proto.Marshal(cloned)
	if err != nil {
		return nil
	}
	redecoded := cloned.ProtoReflect().New().Interface()
	if err := (proto.UnmarshalOptions{Resolver: e2eContractExtensionTypes}).Unmarshal(raw, redecoded); err != nil {
		return nil
	}
	if !proto.HasExtension(redecoded, bladev1.E_Method) {
		return nil
	}
	val, _ := proto.GetExtension(redecoded, bladev1.E_Method).(*bladev1.MethodOptions)
	return val
}

func e2eContractIsGatewayNativeOpenAPIRoute(method, oaPath string) bool {
	switch strings.ToUpper(method) + " " + oaPath {
	case "GET /blade-auth/session/csrf",
		"GET /blade-auth/oauth/validate-token",
		"GET /blade-system/user/export",
		"POST /blade-system/user/import":
		return true
	default:
		return false
	}
}

func e2eContractAssertGenuineGateFailure(t *testing.T, out string, err error, contextDesc string, expectedAnyKeywords ...string) {
	t.Helper()
	require.Error(t, err, "%s: 预期命令失败，实际成功。输出:\n%s", contextDesc, out)
	trimmed := strings.TrimSpace(out)
	require.NotEmpty(t, trimmed, "%s: 失败输出不应为空", contextDesc)
	lower := strings.ToLower(out)
	for _, bogus := range []string{
		"no such file or directory",
		"cannot find the file",
		"cannot find the path",
		"does not exist",
		"cannot find package",
		"is not in std",
		"not formatted with gofmt",
		"undefined:",
		"syntax error:",
	} {
		require.NotContains(t, lower, bogus, "%s: 失败原因疑似环境缺失/编译/格式问题 (%q) 而非真实契约门禁拦截:\n%s", contextDesc, bogus, out)
	}
	if len(expectedAnyKeywords) > 0 {
		var matched bool
		for _, kw := range expectedAnyKeywords {
			if strings.Contains(lower, strings.ToLower(kw)) {
				matched = true
				break
			}
		}
		require.True(t, matched, "%s: 输出未包含预期门禁关键词 %v:\n%s", contextDesc, expectedAnyKeywords, out)
	}
}

func e2eContractAllProtoMethods() map[string]bool {
	out := make(map[string]bool)
	for _, item := range e2eContractExpectedServices() {
		svcs := item.Descriptor.Services()
		for i := 0; i < svcs.Len(); i++ {
			s := svcs.Get(i)
			for j := 0; j < s.Methods().Len(); j++ {
				m := s.Methods().Get(j)
				out["/"+string(s.FullName())+"/"+string(m.Name())] = true
			}
		}
	}
	return out
}

type e2eContractPolicyRule struct {
	Target   string   `json:"target"`
	Methods  []string `json:"methods"`
	Scope    string   `json:"scope"`
	Callers  []string `json:"callers"`
	Identity string   `json:"identity"`
}

func e2eContractReadPolicies(t *testing.T, repoRoot string) []e2eContractPolicyRule {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot, "deploy", "rpc", "policies.json"))
	require.NoError(t, err)
	var rules []e2eContractPolicyRule
	require.NoError(t, json.Unmarshal(raw, &rules))
	return rules
}

func e2eContractResolvePolicy(rules []e2eContractPolicyRule, target, method, caller string) (e2eContractPolicyRule, bool) {
	var fallback e2eContractPolicyRule
	var foundFallback, exactMethod bool
	for _, r := range rules {
		if r.Target != target {
			continue
		}
		allowed := slices.Contains(r.Callers, caller)
		for _, pat := range r.Methods {
			if pat == method {
				if allowed {
					return r, true
				}
				exactMethod = true
			}
			if !foundFallback && allowed && strings.HasSuffix(pat, "/*") && strings.HasPrefix(method, strings.TrimSuffix(pat, "*")) {
				fallback, foundFallback = r, true
			}
		}
	}
	return fallback, foundFallback && !exactMethod
}

func e2eContractParseGoFile(t *testing.T, path string) (*token.FileSet, *ast.File) {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	require.NoError(t, err, "解析 Go 文件失败: %s", path)
	return fset, file
}

func e2eContractContainsCJK(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

func e2eContractVerifyPackageGodoc(t *testing.T, pkgDir string) {
	t.Helper()
	entries, err := os.ReadDir(pkgDir)
	require.NoError(t, err, "目录应存在: %s", pkgDir)
	var goFiles int
	var hasPkgDoc bool
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") || strings.HasSuffix(ent.Name(), "_test.go") {
			continue
		}
		goFiles++
		fullPath := filepath.Join(pkgDir, ent.Name())
		_, f := e2eContractParseGoFile(t, fullPath)
		if f.Doc != nil {
			pkgDocText := strings.TrimSpace(f.Doc.Text())
			require.True(t, e2eContractContainsCJK(pkgDocText), "文件 %s 包级注释应使用中文", fullPath)
			if strings.HasPrefix(pkgDocText, "Package "+f.Name.Name) {
				hasPkgDoc = true
			}
		}
		for _, imp := range f.Imports {
			impPath := strings.Trim(imp.Path.Value, `"`)
			require.False(t, strings.HasPrefix(impPath, "github.com/go-blade/services/"), "底座包 %s 严禁反向依赖业务服务: %s", pkgDir, impPath)
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if ast.IsExported(d.Name.Name) {
					kind := "函数"
					if d.Recv != nil {
						kind = "方法"
					}
					require.NotNil(t, d.Doc, "%s 导出%s %s 缺少 Godoc", fullPath, kind, d.Name.Name)
					docText := strings.TrimSpace(d.Doc.Text())
					require.True(t, strings.HasPrefix(docText, d.Name.Name), "%s %s %s 的 Godoc 应以标识符名称开头: %q", fullPath, kind, d.Name.Name, docText)
					require.True(t, e2eContractContainsCJK(docText), "%s %s %s 的 Godoc 应包含中文说明", fullPath, kind, d.Name.Name)
				}
			case *ast.GenDecl:
				switch d.Tok {
				case token.TYPE:
					for _, spec := range d.Specs {
						ts, ok := spec.(*ast.TypeSpec)
						if !ok || !ast.IsExported(ts.Name.Name) {
							continue
						}
						doc := ts.Doc
						if doc == nil {
							doc = d.Doc
						}
						require.NotNil(t, doc, "%s 导出类型 %s 缺少 Godoc", fullPath, ts.Name.Name)
						docText := strings.TrimSpace(doc.Text())
						require.True(t, strings.HasPrefix(docText, ts.Name.Name), "%s 类型 %s 的 Godoc 应以标识符名称开头", fullPath, ts.Name.Name)
						require.True(t, e2eContractContainsCJK(docText), "%s 类型 %s 的 Godoc 应包含中文说明", fullPath, ts.Name.Name)
					}
				case token.CONST, token.VAR:
					for _, spec := range d.Specs {
						vs, ok := spec.(*ast.ValueSpec)
						if !ok {
							continue
						}
						for _, ident := range vs.Names {
							if !ast.IsExported(ident.Name) {
								continue
							}
							doc := vs.Doc
							if doc == nil {
								doc = d.Doc
							}
							require.NotNil(t, doc, "%s 导出常量/变量 %s 缺少 Godoc", fullPath, ident.Name)
							docText := strings.TrimSpace(doc.Text())
							require.True(t, strings.HasPrefix(docText, ident.Name), "%s 常量/变量 %s 的 Godoc 应以标识符名称开头: %q", fullPath, ident.Name, docText)
							require.True(t, e2eContractContainsCJK(docText), "%s 常量/变量 %s 的 Godoc 应包含中文说明", fullPath, ident.Name)
						}
					}
				}
			}
		}
	}
	require.Greater(t, goFiles, 0, "包 %s 不应为空", pkgDir)
	require.True(t, hasPkgDoc, "包 %s 至少应有一个非测试文件包含中文包级注释 (// Package ...)", pkgDir)
}

func e2eContractResolveOpenAPIRefs(t *testing.T, doc map[string]any) {
	t.Helper()
	var visit func(any)
	visit = func(value any) {
		switch node := value.(type) {
		case map[string]any:
			if ref, ok := node["$ref"].(string); ok {
				require.True(t, strings.HasPrefix(ref, "#/"), "OpenAPI 引用必须为本地引用: %s", ref)
				var target any = doc
				for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
					mapping, ok := target.(map[string]any)
					require.True(t, ok, "无效引用 %s", ref)
					part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
					target, ok = mapping[part]
					require.True(t, ok, "未定义引用 %s", ref)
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
}

func e2eContractCompileProtoInTemp(ctx context.Context, t *testing.T, tmpDir, relProto string) {
	t.Helper()
	out, err := e2eContractRunCmd(ctx, t, tmpDir, nil, "protoc",
		"-I", ".",
		"--go_out=.", "--go_opt=paths=source_relative",
		"--go-grpc_out=.", "--go-grpc_opt=paths=source_relative",
		relProto,
	)
	require.NoError(t, err, "临时目录编译 %s 失败: %s", relProto, out)
}

type e2eContractStack struct {
	db                  *gorm.DB
	commerceDB          *gorm.DB
	mr                  *miniredis.Miniredis
	redisClient         *zeroredis.Redis
	broker              mq.Broker
	svcCtx              *gwsvc.ServiceContext
	server              *rest.Server
	jwt                 *pkgjwt.JWTHandler
	grpcServer          *grpc.Server
	grpcAddr            string
	system              systemv1.SystemServiceClient
	commerce            commercev1.CommerceServiceClient
	commerceDispatch    func(context.Context) (bool, error)
	paymentSrv          *e2eContractPaymentServer
	vpnSrv              *e2eContractVPNServer
	fulfillmentSrv      *e2eContractFulfillmentServer
	reportSrv           *e2eContractReportServer
	fulfillmentAddr     string
	machineIssuer       *pkgrpc.TestMachineIssuer
	businessAccessCalls atomic.Int64
	outboundPolicyDeny  atomic.Bool
	jwtSecret           string
	csrfSecret          string
	allowedOrigin       string
}

func e2eContractNewStack(t *testing.T) *e2eContractStack {
	t.Helper()
	return e2eContractNewStackWithHydra(t, "")
}

func e2eContractNewStackWithHydra(t *testing.T, hydraAdminURL string) *e2eContractStack {
	t.Helper()
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)

	redisClient := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(redisClient)

	sysDSN := "file:e2e_sys_" + strings.ReplaceAll(strings.ReplaceAll(t.Name(), "/", "_"), " ", "_") + "_" + strconv.FormatInt(time.Now().UnixNano(), 10) + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(sysDSN), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent), TranslateError: true})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	commerceDB, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "commerce.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent), TranslateError: true})
	require.NoError(t, err)
	commercePool, err := commerceDB.DB()
	require.NoError(t, err)
	commercePool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = commercePool.Close() })
	require.NoError(t, commerceDB.Use(tenant.NewTenantPlugin()))
	require.NoError(t, commerceDB.Use(database.NewAuditPlugin()))
	require.NoError(t, commerceDB.Use(database.NewDataScopePlugin()))
	require.NoError(t, commercetestkit.CreateSQLiteSchema(context.Background(), commerceDB))

	broker := mq.NewMemoryBroker(mq.Config{
		Driver:      mq.DriverMemory,
		ServiceName: "e2e-contract-broker",
		Workers:     4,
		BufferSize:  512,
	})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	jwtSecret := "e2e-contract-shared-jwt-secret-key-32b!"
	csrfSecret := "e2e-contract-browser-csrf-secret-32b!"
	allowedOrigin := "http://localhost:8080"

	var authServer authv1.AuthServiceServer
	if hydraAdminURL != "" {
		authServer, err = authtestkit.NewEmbeddedHydraAuthServer(db, redisClient, jwtSecret, hydraAdminURL)
	} else {
		authServer, err = authtestkit.NewEmbeddedAuthServer(db, redisClient, jwtSecret, true)
	}
	require.NoError(t, err)
	systemServer, err := systestkit.NewEmbeddedSystemServer(db, broker)
	require.NoError(t, err)
	// 补充受管配置变更审计表，确保 SettingsService 写入链路在 SQLite 内存库完整闭环。
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS blade_setting_audit (
		id INTEGER PRIMARY KEY,
		setting_key TEXT NOT NULL,
		storage_key TEXT NOT NULL,
		param_id INTEGER NOT NULL DEFAULT 0,
		before_source TEXT NOT NULL,
		before_value TEXT NOT NULL DEFAULT '',
		after_source TEXT NOT NULL,
		after_value TEXT NOT NULL DEFAULT '',
		before_version INTEGER NOT NULL DEFAULT 0,
		after_version INTEGER NOT NULL DEFAULT 0,
		operator_user_id INTEGER NOT NULL DEFAULT 0,
		operator_dept_id INTEGER NOT NULL DEFAULT 0,
		operator_account TEXT NOT NULL DEFAULT '',
		trace_id TEXT NOT NULL DEFAULT '',
		tenant_id TEXT NOT NULL DEFAULT '000000',
		create_time DATETIME NOT NULL
	)`).Error)

	deskServer, err := desktestkit.NewEmbeddedDeskServer(db, broker)
	require.NoError(t, err)
	resourceServer, err := resourcetestkit.NewEmbeddedResourceServer(db, broker)
	require.NoError(t, err)

	stack := &e2eContractStack{
		db:            db,
		commerceDB:    commerceDB,
		mr:            mr,
		redisClient:   redisClient,
		broker:        broker,
		jwtSecret:     jwtSecret,
		csrfSecret:    csrfSecret,
		allowedOrigin: allowedOrigin,
	}

	// 启动独立履约服务监听端口，校验机器调用方白名单（仅允许 commerce，拒绝 gateway）。
	fulfillRules := []pkgrpc.TestMachineRule{{
		Target:   "vpn",
		Methods:  []string{"/fulfillment.v1.FulfillmentService/*"},
		Scope:    "blade.rpc.vpn.fulfillment",
		Callers:  []string{"commerce"},
		Identity: "machine",
	}}
	machineIssuer := pkgrpc.NewTestMachineIssuer(t, "commerce", "gateway", "vpn")
	fulfillLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	stack.fulfillmentAddr = fulfillLis.Addr().String()
	stack.machineIssuer = machineIssuer
	stack.fulfillmentSrv = e2eContractNewFulfillmentServer()

	fulfillGRPC := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(machineIssuer.ServerInterceptor(t, "vpn", fulfillRules)))
	fulfillmentv1.RegisterFulfillmentServiceServer(fulfillGRPC, stack.fulfillmentSrv)
	go func() { _ = fulfillGRPC.Serve(fulfillLis) }()
	t.Cleanup(func() { fulfillGRPC.Stop(); _ = fulfillLis.Close() })

	// 组装主业务 gRPC 服务监听端口。
	mainLis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	stack.grpcAddr = mainLis.Addr().String()

	mainConn, err := pkgrpc.Dial(stack.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = mainConn.Close() })
	sysClient := systemv1.NewSystemServiceClient(mainConn)
	stack.system = sysClient

	aiServer, err := aitestkit.NewEmbeddedAIServer(db, broker, sysClient)
	require.NoError(t, err)

	key := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	hash := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("h", 32)))
	registrations := map[string]commercetestkit.FulfillmentProvider{
		"vpn": {
			Name:         "VPN 履约交付方",
			RPC:          pkgrpc.ClientConfig{Target: stack.fulfillmentAddr},
			TenantIDs:    []string{"000000", "shop"},
			SalesEnabled: true,
		},
	}
	commerceServer, commerceAuth, commerceDispatch, err := commercetestkit.NewEmbeddedCommerceWithFulfillment(t, commerceDB, "000000", sysClient, key, hash, registrations, machineIssuer, fulfillRules, e2eContractVPNSalesReader{})
	require.NoError(t, err)
	stack.commerceDispatch = commerceDispatch

	stack.paymentSrv = e2eContractNewPaymentServer(commerceDB)
	stack.vpnSrv = e2eContractNewVPNServer()
	stack.reportSrv = e2eContractNewReportServer()

	fullReg, err := contract.Load(
		authv1.File_api_proto_auth_v1_auth_proto,
		systemv1.File_api_proto_system_v1_system_proto,
		settingsv1.File_api_proto_settings_v1_settings_proto,
		deskv1.File_api_proto_desk_v1_desk_proto,
		reportv1.File_api_proto_report_v1_report_proto,
		resourcev1.File_api_proto_resource_v1_resource_proto,
		aiv1.File_api_proto_ai_v1_ai_proto,
		vpnv1.File_api_proto_vpn_v1_vpn_proto,
		fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
		commercev1.File_api_proto_commerce_v1_commerce_proto,
		commercev1.File_api_proto_commerce_v1_payment_proto,
		commercev1.File_api_proto_commerce_v1_promo_proto,
	)
	require.NoError(t, err)

	authContractIC, err := pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: fullReg,
		Services: []string{authv1.AuthService_ServiceDesc.ServiceName},
	})
	require.NoError(t, err)
	systemContractIC, err := pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: fullReg,
		Services: []string{
			systemv1.SystemService_ServiceDesc.ServiceName,
			settingsv1.SettingsService_ServiceDesc.ServiceName,
		},
	})
	require.NoError(t, err)
	deskContractIC, err := pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: fullReg,
		Services: []string{
			deskv1.DeskService_ServiceDesc.ServiceName,
			reportv1.ReportService_ServiceDesc.ServiceName,
		},
	})
	require.NoError(t, err)
	resourceContractIC, err := pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: fullReg,
		Services: []string{resourcev1.ResourceService_ServiceDesc.ServiceName},
	})
	require.NoError(t, err)
	aiContractIC, err := pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: fullReg,
		Services: []string{aiv1.AIService_ServiceDesc.ServiceName},
	})
	require.NoError(t, err)
	vpnContractIC, err := pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: fullReg,
		Services: []string{
			vpnv1.VPNService_ServiceDesc.ServiceName,
			fulfillmentv1.FulfillmentService_ServiceDesc.ServiceName,
		},
		Authorizer: e2eContractVPNAuthorizer{system: sysClient},
	})
	require.NoError(t, err)

	routeContractAuth := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		switch {
		case strings.HasPrefix(info.FullMethod, "/commerce.v1."):
			return commerceAuth(ctx, req, info, handler)
		case strings.HasPrefix(info.FullMethod, "/auth.v1."):
			return authContractIC(ctx, req, info, handler)
		case strings.HasPrefix(info.FullMethod, "/system.v1."), strings.HasPrefix(info.FullMethod, "/settings.v1."):
			return systemContractIC(ctx, req, info, handler)
		case strings.HasPrefix(info.FullMethod, "/desk.v1."), strings.HasPrefix(info.FullMethod, "/report.v1."):
			return deskContractIC(ctx, req, info, handler)
		case strings.HasPrefix(info.FullMethod, "/resource.v1."):
			return resourceContractIC(ctx, req, info, handler)
		case strings.HasPrefix(info.FullMethod, "/ai.v1."):
			return aiContractIC(ctx, req, info, handler)
		case strings.HasPrefix(info.FullMethod, "/vpn.v1."), strings.HasPrefix(info.FullMethod, "/fulfillment.v1."):
			return vpnContractIC(ctx, req, info, handler)
		default:
			return systemContractIC(ctx, req, info, handler)
		}
	}

	grpcServer := pkgrpc.NewServer(
		grpc.MaxRecvMsgSize(20*1024*1024+4096),
		grpc.ChainUnaryInterceptor(
			func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
				if info.FullMethod == systemv1.SystemService_ResolveBusinessAccess_FullMethodName {
					stack.businessAccessCalls.Add(1)
				}
				if stack.outboundPolicyDeny.Load() && strings.HasPrefix(info.FullMethod, "/commerce.v1.") {
					return nil, status.Error(codes.Unimplemented, "出站内网 RPC 未获授权")
				}
				if info.FullMethod == commercev1.CommercePaymentService_NotifyPayment_FullMethodName {
					md, _ := metadata.FromIncomingContext(ctx)
					if pkgrpc.HasUserIdentityMetadata(md) {
						return nil, status.Error(codes.PermissionDenied, "支付通知需要网关机器身份")
					}
					if pkgrpc.MachineCaller(ctx) == "" {
						tids := md.Get(pkgrpc.MetadataTenantID)
						if len(tids) != 1 || tids[0] != "000000" {
							return nil, status.Error(codes.PermissionDenied, "经营租户不匹配")
						}
						return stack.paymentSrv.NotifyPayment(tenant.WithTenant(ctx, "000000"), req.(*commercev1.PaymentNotificationRequest))
					}
				}
				// 进程内 E2E 未启用 mTLS/JWKS 机器令牌时，仅对无用户委托头的匿名 EITHER 方法执行租户头校验后放行，
				// 其余所有 USER、携带用户委托头的 EITHER、REALTIME_RESOLVE 与未注册方法均交由各自服务的契约拦截器执行。
				if !pkgrpc.MachineAuthenticationEnabled() && pkgrpc.MachineCaller(ctx) == "" {
					md, _ := metadata.FromIncomingContext(ctx)
					if !pkgrpc.HasUserIdentityMetadata(md) {
						if mSpec, ok := fullReg.Method(info.FullMethod); ok && mSpec.RPC.Identity == contract.RpcIdentityEither {
							tids := md.Get(pkgrpc.MetadataTenantID)
							if len(tids) != 1 || pkgjwt.RPCTenantScope(tids[0]) == "" {
								return nil, status.Error(codes.PermissionDenied, "租户标识无效")
							}
							return next(tenant.WithTenant(ctx, tids[0]), req)
						}
					}
				}
				return routeContractAuth(ctx, req, info, next)
			},
		),
	)
	authv1.RegisterAuthServiceServer(grpcServer, authServer)
	systemv1.RegisterSystemServiceServer(grpcServer, systemServer)
	if settingsSrv, ok := systemServer.(settingsv1.SettingsServiceServer); ok {
		settingsv1.RegisterSettingsServiceServer(grpcServer, settingsSrv)
	}
	deskv1.RegisterDeskServiceServer(grpcServer, deskServer)
	reportv1.RegisterReportServiceServer(grpcServer, stack.reportSrv)
	resourcev1.RegisterResourceServiceServer(grpcServer, resourceServer)
	aiv1.RegisterAIServiceServer(grpcServer, aiServer)
	commercev1.RegisterCommerceServiceServer(grpcServer, commerceServer)
	commercev1.RegisterCommercePaymentServiceServer(grpcServer, stack.paymentSrv)
	commercev1.RegisterCommercePromoServiceServer(grpcServer, &commercev1.UnimplementedCommercePromoServiceServer{})
	vpnv1.RegisterVPNServiceServer(grpcServer, stack.vpnSrv)
	stack.grpcServer = grpcServer

	go func() { _ = grpcServer.Serve(mainLis) }()
	t.Cleanup(func() { grpcServer.Stop(); _ = mainLis.Close() })

	e2eContractSeedDatabase(t, db)

	gwCfg := gwcfg.Config{
		RestConf: rest.RestConf{
			Host: "127.0.0.1",
			Port: 0,
		},
		Redis: pkgredis.Config{
			Host: mr.Addr(),
			Type: zeroredis.NodeType,
		},
		CommerceTenantID:   "000000",
		CORSAllowedOrigins: []string{allowedOrigin},
		BrowserSession: gwcfg.BrowserSessionConfig{
			Enabled:     true,
			Development: true,
			CSRFSecret:  csrfSecret,
		},
		Auth: gwcfg.AuthConfig{
			AccessSecret: jwtSecret,
			Whitelist: []string{
				"/ping",
			},
		},
		Upstreams: gwcfg.UpstreamConfig{
			Auth:     pkgrpc.ClientConfig{Target: stack.grpcAddr, DisableBreaker: true},
			System:   pkgrpc.ClientConfig{Target: stack.grpcAddr, DisableBreaker: true},
			Desk:     pkgrpc.ClientConfig{Target: stack.grpcAddr, DisableBreaker: true},
			Resource: pkgrpc.ClientConfig{Target: stack.grpcAddr, DisableBreaker: true},
			AI:       pkgrpc.ClientConfig{Target: stack.grpcAddr, DisableBreaker: true},
			Commerce: pkgrpc.ClientConfig{Target: stack.grpcAddr, DisableBreaker: true},
			VPN:      pkgrpc.ClientConfig{Target: stack.grpcAddr, DisableBreaker: true},
		},
	}

	svcCtx := gwsvc.NewServiceContext(gwCfg, broker)
	t.Cleanup(svcCtx.Close)
	stack.svcCtx = svcCtx
	stack.jwt = svcCtx.JWTHandler
	stack.commerce = svcCtx.CommerceClient

	server := rest.MustNewServer(gwCfg.RestConf)
	t.Cleanup(server.Stop)
	gwhandler.RegisterHandlers(server, svcCtx)
	stack.server = server
	return stack
}

func e2eContractSeedDatabase(t *testing.T, db *gorm.DB) {
	t.Helper()
	now := time.Now().UTC()
	hashBytes, err := bcrypt.GenerateFromPassword([]byte("admin123"), bcrypt.MinCost)
	require.NoError(t, err)
	hash := string(hashBytes)

	require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_tenant (id,tenant_id,tenant_name,status,is_deleted,create_time,update_time) VALUES (1,'000000','默认管理租户',1,0,?,?),(2,'100001','租户100001',1,0,?,?)", now, now, now, now).Error)
	require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_dept (id,tenant_id,parent_id,dept_name,full_name,sort,is_deleted,create_time,update_time) VALUES (100,'000000',0,'总部','总部门',1,0,?,?),(101,'000000',100,'研发部','研发部门',2,0,?,?),(200,'100001',0,'分部','分部门',1,0,?,?)", now, now, now, now, now, now).Error)
	require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_role (id,tenant_id,role_name,role_alias,data_scope_type,status,is_deleted,create_time,update_time) VALUES (10,'000000','超级管理员','administrator',1,1,0,?,?),(11,'000000','普通买家','buyer',5,1,0,?,?),(12,'000000','只读审计员','viewer',1,1,0,?,?),(13,'000000','运营专员','operator',1,1,0,?,?),(20,'100001','租户管理员','administrator',1,1,0,?,?)", now, now, now, now, now, now, now, now, now, now).Error)
	require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_user (id,tenant_id,account,password,name,real_name,dept_id,role_id,status,is_deleted,create_time,update_time) VALUES (1001,'000000','admin',?,'管理员','管理员',100,'10',1,0,?,?),(1002,'000000','buyer',?,'买家','买家',101,'11',1,0,?,?),(1003,'000000','viewer',?,'只读员','只读员',100,'12',1,0,?,?),(1004,'000000','operator',?,'运营','运营',100,'13',1,0,?,?),(2001,'100001','tenant_a',?,'租户A','租户A',200,'20',1,0,?,?)", hash, now, now, hash, now, now, hash, now, now, hash, now, now, hash, now, now).Error)

	// 写入全量权限菜单并授权给超级管理员/买家/只读角色，确保各域实时 RBAC 校验有真实库表记录支撑。
	allActions := []string{
		"commerce:catalog:view", "commerce:catalog:edit", "commerce:catalog:publish", "commerce:catalog:delete",
		"commerce:inventory:import", "commerce:inventory:view", "commerce:asset:adjust", "commerce:order:view",
		"commerce:settings:view", "commerce:settings:edit",
		commercev1.PermissionPaymentSettingsView, commercev1.PermissionPaymentSettingsEdit,
		commercev1.PermissionPromoView, commercev1.PermissionPromoEdit,
		commercev1.PermissionPromoCodeGenerate, commercev1.PermissionPromoCodeExport,
		commercev1.PermissionMyRecharge, commercev1.PermissionRechargeView, commercev1.PermissionRechargeRefund,
		commercev1.PermissionPaymentReconcileView, commercev1.PermissionPaymentReconcileResolve,
		commercev1.PermissionShopView, commercev1.PermissionShopRedeem, commercev1.PermissionMyAssets,
		commercev1.PermissionMyOrders, commercev1.PermissionMyDelivery,
		vpnv1.PermissionSettingsView, vpnv1.PermissionSettingsEdit,
		vpnv1.PermissionSubscriptionGrant, vpnv1.PermissionSubscriptionView, vpnv1.PermissionSubscriptionLink,
		"user:list", "user:add", "user:edit", "user:delete", "user:export", "user:reset",
		"dept:add", "dept:delete", "role:list", "role:add", "role:delete",
		"notice:add", "notice:delete", "attach:list", "attach:delete", "oss:list", "oss:add", "oss:delete",
		"ai:prompt:view", "ai:prompt:create", "ai:prompt:edit", "ai:prompt:publish",
		"report:view", "report:preview", "report:create", "report:design",
		"client:view", "client:create", "client:edit",
	}
	for idx, act := range allActions {
		menuID := 5000 + int64(idx)
		require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_menu (id,parent_id,code,name,category,action,status,is_deleted,create_time,update_time) VALUES (?,0,?,?,2,?,1,0,?,?)",
			menuID, fmt.Sprintf("perm_%d", idx), act, act, now, now).Error)
		require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_role_menu (id,role_id,menu_id) VALUES (?,10,?)", 6000+int64(idx), menuID).Error)
		require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_role_menu (id,role_id,menu_id) VALUES (?,20,?)", 7000+int64(idx), menuID).Error)
	}

	buyerActions := map[string]bool{
		commercev1.PermissionMyRecharge:  true,
		commercev1.PermissionShopView:    true,
		commercev1.PermissionShopRedeem:  true,
		commercev1.PermissionMyAssets:    true,
		commercev1.PermissionMyOrders:    true,
		commercev1.PermissionMyDelivery:  true,
		vpnv1.PermissionSubscriptionView: true,
		vpnv1.PermissionSubscriptionLink: true,
	}
	for idx, act := range allActions {
		menuID := 5000 + int64(idx)
		if buyerActions[act] {
			require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_role_menu (id,role_id,menu_id) VALUES (?,11,?)", 8000+int64(idx), menuID).Error)
		}
		if act == commercev1.PermissionPaymentSettingsView || act == "user:list" {
			require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_role_menu (id,role_id,menu_id) VALUES (?,12,?)", 9000+int64(idx), menuID).Error)
		}
		if act == "commerce:catalog:view" || act == "commerce:asset:adjust" {
			require.NoError(t, db.Exec("INSERT OR IGNORE INTO blade_role_menu (id,role_id,menu_id) VALUES (?,13,?)", 10000+int64(idx), menuID).Error)
		}
	}
}

func (s *e2eContractStack) mintToken(t *testing.T, tenantID string, userID int64, roleID, roleName, account string) string {
	t.Helper()
	tok, err := s.jwt.GenerateToken(pkgjwt.TokenPayload{
		TenantID: tenantID,
		UserID:   userID,
		DeptID:   100,
		RoleID:   roleID,
		RoleName: roleName,
		Account:  account,
		UserName: account,
	})
	require.NoError(t, err)
	return tok.AccessToken
}

func (s *e2eContractStack) doHTTP(t *testing.T, method, path, token, tenantID, contentType, body string, extraHeaders ...map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" || method == http.MethodPost || method == http.MethodPut {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if token != "" {
		req.Header.Set("Blade-Auth", "bearer "+token)
	}
	if tenantID != "" {
		req.Header.Set(tenant.HeaderTenantID, tenantID)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for _, hdrs := range extraHeaders {
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
	}
	w := httptest.NewRecorder()
	s.server.ServeHTTP(w, req)
	return w
}

func (s *e2eContractStack) decodeEnvelope(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out), "status=%d body=%s", w.Code, w.Body.String())
	return out
}

// e2eContractPaymentServer 提供有状态的支付配置、充值下单、退款、对账差异与回调测试替身。
type e2eContractPaymentServer struct {
	commercev1.UnimplementedCommercePaymentServiceServer
	mu              sync.Mutex
	commerceDB      *gorm.DB
	enabled         bool
	revision        int
	merchants       map[string]*commercev1.PaymentMerchant
	merchantSecrets map[string]map[string]string
	bindings        map[string]*commercev1.PaymentBinding
	packages        map[string]*commercev1.RechargePackage
	customPolicy    *commercev1.CustomRechargePolicy
	orders          map[string]*commercev1.RechargeOrder
	refunds         map[string][]*commercev1.RechargeRefund
	discrepancies   map[string]*commercev1.RechargeDiscrepancy
	lastCheckout    *commercev1.CheckoutRechargeRequest
	lastNotify      *commercev1.PaymentNotificationRequest
	nextID          int64
}

func e2eContractNewPaymentServer(commerceDB *gorm.DB) *e2eContractPaymentServer {
	return &e2eContractPaymentServer{
		commerceDB:      commerceDB,
		merchants:       make(map[string]*commercev1.PaymentMerchant),
		merchantSecrets: make(map[string]map[string]string),
		bindings:        make(map[string]*commercev1.PaymentBinding),
		packages:        make(map[string]*commercev1.RechargePackage),
		customPolicy: &commercev1.CustomRechargePolicy{
			Enabled: false, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "500000",
			IntegerYuanOnly: true, ApplyTierBonus: true, QuickAmountsFen: []string{"2000", "5000"}, Revision: "0",
		},
		orders:  make(map[string]*commercev1.RechargeOrder),
		refunds: make(map[string][]*commercev1.RechargeRefund),
		discrepancies: map[string]*commercev1.RechargeDiscrepancy{
			"9007199254745901": {
				Id:         "9007199254745901",
				MerchantId: "9007199254745101",
				RechargeId: "9007199254745001",
				Kind:       "ORPHAN_PAID",
				Reference:  "MCH-REF-9001",
				State:      "OPEN",
				UpdatedAt:  "2026-12-04T00:00:00Z",
			},
		},
		nextID: 9007199254745000,
	}
}

func (p *e2eContractPaymentServer) GetPaymentSettings(_ context.Context, _ *commercev1.Empty) (*commercev1.PaymentSettings, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := &commercev1.PaymentSettings{
		Enabled:      p.enabled,
		Revision:     strconv.Itoa(p.revision),
		CustomPolicy: p.customPolicy,
		Addresses:    &commercev1.PaymentAddresses{NotifyOrigin: "https://pay.example.test", ReturnUrl: "https://web.example.test/return", Revision: "1"},
	}
	for _, m := range p.merchants {
		out.Merchants = append(out.Merchants, m)
	}
	for _, b := range p.bindings {
		out.Bindings = append(out.Bindings, b)
	}
	for _, pkg := range p.packages {
		out.Packages = append(out.Packages, pkg)
	}
	return out, nil
}

func (p *e2eContractPaymentServer) SavePaymentSettings(_ context.Context, req *commercev1.SavePaymentSettingsRequest) (*commercev1.PaymentSettings, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if req.GetAddresses() == nil {
		p.enabled = req.GetEnabled()
	}
	p.revision++
	return &commercev1.PaymentSettings{Enabled: p.enabled, Revision: strconv.Itoa(p.revision), CustomPolicy: p.customPolicy}, nil
}

func (p *e2eContractPaymentServer) SavePaymentMerchant(_ context.Context, req *commercev1.SavePaymentMerchantRequest) (*commercev1.PaymentMerchant, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := req.GetId()
	if id == "" {
		p.nextID++
		id = strconv.FormatInt(p.nextID, 10)
	}
	configured := len(req.GetCredentialFields()) > 0
	if configured {
		p.merchantSecrets[id] = req.GetCredentialFields()
	} else if _, ok := p.merchantSecrets[id]; ok {
		configured = true
	}
	m := &commercev1.PaymentMerchant{
		Id: id, Channel: req.GetChannel(), MerchantRef: req.GetMerchantRef(), AppRef: req.GetAppRef(),
		Name: req.GetName(), Enabled: req.GetEnabled(), Revision: "1",
		CredentialConfigured: configured, GatewayUrl: req.GetGatewayUrl(), NotifyUrl: req.GetNotifyUrl(), CredentialVersion: "1",
	}
	p.merchants[id] = m
	return m, nil
}

func (p *e2eContractPaymentServer) DeletePaymentMerchant(_ context.Context, req *commercev1.DeletePaymentMerchantRequest) (*commercev1.DeletePaymentMerchantReply, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.merchants, req.GetId())
	delete(p.merchantSecrets, req.GetId())
	return &commercev1.DeletePaymentMerchantReply{Id: req.GetId()}, nil
}

func (p *e2eContractPaymentServer) SavePaymentBinding(_ context.Context, req *commercev1.SavePaymentBindingRequest) (*commercev1.PaymentBinding, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := &commercev1.PaymentBinding{Method: req.GetMethod(), MerchantId: req.GetMerchantId(), Enabled: req.GetEnabled(), Revision: "1", Sort: req.GetSort()}
	p.bindings[req.GetMethod()] = b
	return b, nil
}

func (p *e2eContractPaymentServer) SaveRechargePackage(_ context.Context, req *commercev1.SaveRechargePackageRequest) (*commercev1.RechargePackage, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := req.GetId()
	if id == "" {
		p.nextID++
		id = strconv.FormatInt(p.nextID, 10)
	}
	pkg := &commercev1.RechargePackage{
		Id: id, Name: req.GetName(), AmountFen: req.GetAmountFen(), Points: req.GetPoints(),
		Sort: req.GetSort(), Enabled: req.GetEnabled(), Revision: "1", Badge: req.GetBadge(),
	}
	p.packages[id] = pkg
	return pkg, nil
}

func (p *e2eContractPaymentServer) SaveCustomRechargePolicy(_ context.Context, req *commercev1.SaveCustomRechargePolicyRequest) (*commercev1.CustomRechargePolicy, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.customPolicy = &commercev1.CustomRechargePolicy{
		Enabled: req.GetEnabled(), PointsPerYuan: req.GetPointsPerYuan(), MinAmountFen: req.GetMinAmountFen(),
		MaxAmountFen: req.GetMaxAmountFen(), IntegerYuanOnly: req.GetIntegerYuanOnly(),
		ApplyTierBonus: req.GetApplyTierBonus(), QuickAmountsFen: req.GetQuickAmountsFen(), Revision: "1",
	}
	return p.customPolicy, nil
}

func (p *e2eContractPaymentServer) TestPaymentMerchant(_ context.Context, req *commercev1.IDRequest) (*commercev1.PaymentMerchantDiagnostic, error) {
	return &commercev1.PaymentMerchantDiagnostic{
		MerchantId: req.GetId(), Channel: "ALIPAY", Healthy: true, LatencyMs: 18,
		Checks: []*commercev1.DiagnosticCheck{{Code: "PROTOCOL", Ok: true, Detail: "ok"}},
	}, nil
}

func (p *e2eContractPaymentServer) ListRechargeOptions(_ context.Context, _ *commercev1.RechargeOptionsRequest) (*commercev1.RechargeOptions, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := &commercev1.RechargeOptions{Enabled: p.enabled, CustomPolicy: p.customPolicy}
	for _, pkg := range p.packages {
		out.Packages = append(out.Packages, pkg)
	}
	for m := range p.bindings {
		out.Methods = append(out.Methods, m)
	}
	return out, nil
}

func (p *e2eContractPaymentServer) CheckoutRecharge(_ context.Context, req *commercev1.CheckoutRechargeRequest) (*commercev1.RechargeCheckout, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lastCheckout = req
	p.nextID++
	id := strconv.FormatInt(p.nextID, 10)
	amount := req.GetAmountFen()
	points := req.GetExpectedPoints()
	if pkg, ok := p.packages[req.GetPackageId()]; ok {
		amount = pkg.GetAmountFen()
		points = pkg.GetPoints()
	}
	if points == "" {
		points = "100"
	}
	order := &commercev1.RechargeOrder{
		Id: id, AmountFen: amount, Currency: "CNY", Points: points, Method: req.GetMethod(),
		PaymentState: "PENDING", CreditState: "PENDING", PricingMode: req.GetPricingMode(),
	}
	p.orders[id] = order
	return &commercev1.RechargeCheckout{
		Order:       order,
		Instruction: &commercev1.PaymentInstruction{Kind: "QR", Value: "https://pay.example.test/qr/" + id},
	}, nil
}

func (p *e2eContractPaymentServer) NotifyPayment(ctx context.Context, req *commercev1.PaymentNotificationRequest) (*commercev1.PaymentNotificationReply, error) {
	p.mu.Lock()
	p.lastNotify = req
	for _, o := range p.orders {
		o.PaymentState = "PAID"
		o.CreditState = "CREDITED"
	}
	p.mu.Unlock()
	if req.GetChannel() == "WECHAT" {
		return &commercev1.PaymentNotificationReply{Status: http.StatusNoContent}, nil
	}
	return &commercev1.PaymentNotificationReply{Status: http.StatusOK, Body: []byte("success")}, nil
}

func (p *e2eContractPaymentServer) GetRecharge(_ context.Context, req *commercev1.IDRequest) (*commercev1.AdminRechargeOrder, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ord, ok := p.orders[req.GetId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "充值订单不存在")
	}
	return &commercev1.AdminRechargeOrder{
		Order:   ord,
		BuyerId: "1002",
		Channel: ord.GetMethod(),
		Refunds: p.refunds[ord.GetId()],
	}, nil
}

func (p *e2eContractPaymentServer) RefundRecharge(_ context.Context, req *commercev1.RefundRechargeRequest) (*commercev1.RechargeRefund, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ord, ok := p.orders[req.GetRechargeId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "充值订单不存在")
	}
	p.nextID++
	refundID := strconv.FormatInt(p.nextID, 10)
	refund := &commercev1.RechargeRefund{
		Id:               refundID,
		RechargeId:       ord.GetId(),
		State:            "SUCCEEDED",
		AmountFen:        ord.GetAmountFen(),
		HeldPoints:       ord.GetPoints(),
		MerchantRefundNo: "RF-" + refundID,
		RequestId:        req.GetRequestId(),
		Reason:           req.GetReason(),
	}
	ord.RefundState = "SUCCEEDED"
	p.refunds[ord.GetId()] = append(p.refunds[ord.GetId()], refund)
	return refund, nil
}

func (p *e2eContractPaymentServer) ListRechargeDiscrepancies(_ context.Context, req *commercev1.RechargeDiscrepancyListRequest) (*commercev1.RechargeDiscrepancyList, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var records []*commercev1.RechargeDiscrepancy
	for _, d := range p.discrepancies {
		if req.GetState() != "" && d.GetState() != req.GetState() {
			continue
		}
		if req.GetMerchantId() != "" && d.GetMerchantId() != req.GetMerchantId() {
			continue
		}
		records = append(records, d)
	}
	slices.SortFunc(records, func(a, b *commercev1.RechargeDiscrepancy) int {
		return strings.Compare(a.GetId(), b.GetId())
	})
	cur := req.GetCurrent()
	if cur < 1 {
		cur = 1
	}
	sz := req.GetSize()
	if sz < 1 {
		sz = 20
	}
	return &commercev1.RechargeDiscrepancyList{
		Records: records,
		Total:   strconv.Itoa(len(records)),
		Current: cur,
		Size:    sz,
	}, nil
}

func (p *e2eContractPaymentServer) ResolveRechargeDiscrepancy(_ context.Context, req *commercev1.ResolveRechargeDiscrepancyRequest) (*commercev1.RechargeDiscrepancy, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	d, ok := p.discrepancies[req.GetId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "差异记录不存在")
	}
	d.State = "RESOLVED"
	d.Resolution = req.GetResolution()
	d.UpdatedAt = "2026-12-04T01:00:00Z"
	return d, nil
}

type e2eContractVPNAuthorizer struct {
	system systemv1.SystemServiceClient
}

func (a e2eContractVPNAuthorizer) Authorize(ctx context.Context, permissions []string, mode contract.PermissionMode, targetUserID snowflake.ID) (context.Context, snowflake.ID, error) {
	claims := pkgjwt.FromClaims(ctx)
	if claims == nil || claims.UserID <= 0 || claims.TenantID == "" {
		return ctx, 0, status.Error(codes.Unauthenticated, "身份无效")
	}
	// 清空入站 metadata，由 mainConn 的 ClientUnaryInterceptor 自动透传单值租户与用户委托上下文。
	callCtx := metadata.NewOutgoingContext(ctx, nil)

	authorizeOne := func(perm string) (context.Context, snowflake.ID, error) {
		resp, err := a.system.ResolveBusinessAccess(callCtx, &systemv1.ResolveBusinessAccessRequest{
			Permission:   perm,
			TargetUserId: targetUserID.Int64(),
		})
		if err != nil {
			return ctx, 0, err
		}
		if resp == nil || !resp.GetAllowed() {
			return ctx, 0, status.Error(codes.PermissionDenied, "无操作权限")
		}
		scope := database.DataScope{
			Type:        database.DataScopeUnion,
			UserID:      claims.UserID,
			DeptID:      resp.GetDeptId(),
			IncludeSelf: resp.GetIncludeSelf(),
			DeptIDs:     slices.Clone(resp.GetDeptIds()),
			DeptColumn:  "owner_dept_id",
			UserColumn:  "owner_user_id",
		}
		if resp.GetAllData() {
			scope = database.DataScope{Type: database.DataScopeAll}
		}
		current := *claims
		current.DeptID = resp.GetDeptId()
		return database.WithDataScope(pkgjwt.WithClaims(ctx, &current), scope), snowflake.ID(resp.GetTargetDeptId()), nil
	}

	if mode == contract.PermissionModeAny {
		var lastErr error
		for _, perm := range permissions {
			nextCtx, dept, err := authorizeOne(perm)
			if err == nil {
				return nextCtx, dept, nil
			}
			lastErr = err
		}
		if lastErr != nil {
			return ctx, 0, lastErr
		}
		return ctx, 0, status.Error(codes.PermissionDenied, "无操作权限")
	}

	var outCtx context.Context
	var outDept snowflake.ID
	for i, perm := range permissions {
		nextCtx, dept, err := authorizeOne(perm)
		if err != nil {
			return ctx, 0, err
		}
		if i == 0 {
			outCtx, outDept = nextCtx, dept
		}
	}
	if outCtx == nil {
		return ctx, 0, status.Error(codes.PermissionDenied, "无操作权限")
	}
	return outCtx, outDept, nil
}

// e2eContractVPNServer 提供 camelCase 字段一致的 VPN 订阅测试替身。
type e2eContractVPNServer struct {
	vpnv1.UnimplementedVPNServiceServer
	mu            sync.Mutex
	subscriptions []*vpnv1.SubscriptionView
}

func e2eContractNewVPNServer() *e2eContractVPNServer {
	return &e2eContractVPNServer{
		subscriptions: []*vpnv1.SubscriptionView{
			{
				Id: 9007199254746001, PlanId: 9007199254746002, VersionId: 9007199254746003,
				VersionNo: 1, PlanName: "旗舰月付套餐", DurationDays: 30, QuotaBytes: 107374182400,
				State: "ACTIVE", StartsAt: 1733220000, ExpiresAt: 1735812000, ServiceExpiresAt: 1735812000,
			},
		},
	}
}

func (v *e2eContractVPNServer) ListMySubscriptions(_ context.Context, req *vpnv1.ListMySubscriptionsRequest) (*vpnv1.ListMySubscriptionsResponse, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return &vpnv1.ListMySubscriptionsResponse{
		Records: v.subscriptions,
		Total:   int64(len(v.subscriptions)),
		Current: req.GetCurrent(),
		Size:    req.GetSize(),
	}, nil
}

func (v *e2eContractVPNServer) GetMySubscriptionLink(_ context.Context, req *vpnv1.SubscriptionIDRequest) (*vpnv1.SubscriptionLink, error) {
	return &vpnv1.SubscriptionLink{Url: fmt.Sprintf("https://sub.example.test/link/%d", req.GetId())}, nil
}

func (v *e2eContractVPNServer) GrantSubscription(_ context.Context, req *vpnv1.GrantSubscriptionRequest) (*vpnv1.SubscriptionView, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	sub := &vpnv1.SubscriptionView{
		Id: 9007199254746099, VersionId: req.GetVersionId(), VersionNo: 1, PlanName: "授权发放",
		DurationDays: 30, QuotaBytes: 53687091200, State: "ACTIVE",
	}
	v.subscriptions = append(v.subscriptions, sub)
	return sub, nil
}

// e2eContractFulfillmentServer 实现内部机器履约测试服务。
type e2eContractFulfillmentServer struct {
	fulfillmentv1.UnimplementedFulfillmentServiceServer
	submitted atomic.Int64
}

func e2eContractNewFulfillmentServer() *e2eContractFulfillmentServer {
	return &e2eContractFulfillmentServer{}
}

func (f *e2eContractFulfillmentServer) GetEntitlementVersion(_ context.Context, req *fulfillmentv1.GetEntitlementVersionRequest) (*fulfillmentv1.EntitlementVersion, error) {
	return &fulfillmentv1.EntitlementVersion{
		VersionId: req.GetVersionId(), Title: "VPN 月卡权益", MaxQuantity: 1,
		DisplayItems: []*fulfillmentv1.DisplayItem{{Label: "时长", Value: "30 天"}},
	}, nil
}

func (f *e2eContractFulfillmentServer) ListEntitlementVersions(ctx context.Context, req *fulfillmentv1.ListEntitlementVersionsRequest) (*fulfillmentv1.ListEntitlementVersionsResponse, error) {
	v, err := f.GetEntitlementVersion(ctx, &fulfillmentv1.GetEntitlementVersionRequest{VersionId: "vpn-month-v1"})
	return &fulfillmentv1.ListEntitlementVersionsResponse{Current: req.GetCurrent(), Size: req.GetSize(), Total: 1, Records: []*fulfillmentv1.EntitlementVersion{v}}, err
}

func (f *e2eContractFulfillmentServer) PreviewPurchase(ctx context.Context, req *fulfillmentv1.PreviewPurchaseRequest) (*fulfillmentv1.PurchasePreview, error) {
	v, err := f.GetEntitlementVersion(ctx, &fulfillmentv1.GetEntitlementVersionRequest{VersionId: req.GetVersionId()})
	if err != nil {
		return nil, err
	}
	return &fulfillmentv1.PurchasePreview{
		Terms:        &fulfillmentv1.PurchaseTerms{Action: "activate"},
		Version:      v,
		DurationDays: 30,
		QuotaBytes:   107374182400,
	}, nil
}

func (f *e2eContractFulfillmentServer) SubmitFulfillment(_ context.Context, req *fulfillmentv1.SubmitFulfillmentRequest) (*fulfillmentv1.FulfillmentResult, error) {
	f.submitted.Add(1)
	return &fulfillmentv1.FulfillmentResult{
		FulfillmentId: req.GetFulfillmentId(),
		Status:        fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED,
		ResourceId:    "sub-9007199254746001",
	}, nil
}

// e2eContractReportServer 实现报表域测试服务。
type e2eContractReportServer struct {
	reportv1.UnimplementedReportServiceServer
}

func e2eContractNewReportServer() *e2eContractReportServer {
	return &e2eContractReportServer{}
}

func (r *e2eContractReportServer) ListReports(_ context.Context, req *reportv1.ListReportsRequest) (*reportv1.ListReportsResponse, error) {
	return &reportv1.ListReportsResponse{
		Records: []*reportv1.ReportInfo{{Id: 9007199254747001, Name: "月度经营报表", Revision: 1, State: "PUBLISHED"}},
		Total:   1, Current: req.GetCurrent(), Size: req.GetSize(),
	}, nil
}

func (r *e2eContractReportServer) PreviewReport(_ context.Context, _ *reportv1.PreviewReportRequest) (*reportv1.PreviewReportResponse, error) {
	return &reportv1.PreviewReportResponse{Html: "<html><body><h1>Report Preview</h1></body></html>", Revision: 1}, nil
}

func e2eContractParseProtoMethodNames(raw string) []string {
	re := regexp.MustCompile(`(?m)^\s*rpc\s+([A-Za-z0-9_]+)\s*\(`)
	matches := re.FindAllStringSubmatch(raw, -1)
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		out = append(out, m[1])
	}
	return out
}

func e2eContractWaitCondition(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.Fail(t, msg)
}

func e2eContractMustMarshalJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

type e2eContractVPNSalesReader struct{}

func (e2eContractVPNSalesReader) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	return settings.BoolResult{Value: true}, nil
}
