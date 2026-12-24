package publishnacos

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/nacosv3"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type memoryConfigPublisher struct {
	configs    map[string]string
	published  []vo.ConfigParam
	readError  error
	writeFail  bool
	staleRead  bool
	readLag    int
	closeCount int
}

func (m *memoryConfigPublisher) CloseClient() {
	m.closeCount++
}

func (m *memoryConfigPublisher) GetConfig(param vo.ConfigParam) (string, error) {
	if len(m.published) > 0 && m.readLag > 0 {
		m.readLag--
		return "", nil
	}
	return m.configs[param.DataId], m.readError
}

func (m *memoryConfigPublisher) PublishConfig(param vo.ConfigParam) (bool, error) {
	m.published = append(m.published, param)
	if m.writeFail {
		return false, nil
	}
	if !m.staleRead {
		m.configs[param.DataId] = param.Content
	}
	return true, nil
}

func TestPublishMissingConfig(t *testing.T) {
	nc := pkgconfig.NacosConfig{DataID: "ai-api.yaml", Group: pkgconfig.DefaultGroup, SharedConfigs: []string{"blade-common.yaml"}}
	nc.ClientConfig.NamespaceID = "dev-go"
	source := "Name: ai-api\nPort: 8892\n"
	client := &memoryConfigPublisher{configs: map[string]string{"blade-common.yaml": "Mode: dev\n"}}
	if _, err := publishMissingConfig(context.Background(), client, nc, source, true, false); err == nil || !strings.Contains(err.Error(), "不存在") {
		t.Fatalf("check 模式应检测到 AI 配置缺失，实际为 %v", err)
	}
	if len(client.published) != 0 {
		t.Fatal("check 模式不应写入配置")
	}
	created, err := publishMissingConfig(context.Background(), client, nc, source, false, false)
	if err != nil || !created || len(client.published) != 1 {
		t.Fatalf("补发失败：created=%t err=%v", created, err)
	}
	if param := client.published[0]; param.DataId != nc.DataID || param.Group != nc.Group || param.Type != "yaml" {
		t.Fatal("发布必须保留 DataID、Group 与 YAML 类型")
	}
	created, err = publishMissingConfig(context.Background(), client, nc, strings.ReplaceAll(source, "\n", "\r\n"), false, false)
	if err != nil || created || len(client.published) != 1 {
		t.Fatalf("重复执行不应重新发布：created=%t err=%v", created, err)
	}
}

// TestPublishPreservesExistingConfig 验证重复启动保留已经在 Nacos 中更新的配置。
func TestPublishPreservesExistingConfig(t *testing.T) {
	nc := pkgconfig.NacosConfig{DataID: "ai-api.yaml", Group: pkgconfig.DefaultGroup}
	const source = "Name: ai-api\nPort: 8892\n"
	const deployed = "Name: ai-api\nPort: 8992\n"
	client := &memoryConfigPublisher{configs: map[string]string{nc.DataID: deployed}}
	created, err := publishMissingConfig(t.Context(), client, nc, source, false, true)
	if err != nil || created || len(client.published) != 0 || client.configs[nc.DataID] != deployed {
		t.Fatalf("初始化应保留已发布配置，created=%t err=%v", created, err)
	}
}

func TestPublishConfigRefusesUnsafeWrites(t *testing.T) {
	nc := pkgconfig.NacosConfig{DataID: "ai-api.yaml", Group: pkgconfig.DefaultGroup, SharedConfigs: []string{"blade-common.yaml"}}
	for _, test := range []struct {
		name    string
		configs map[string]string
		source  string
		readErr error
	}{
		{name: "missing shared config", configs: map[string]string{}, source: "Name: ai-api"},
		{name: "different existing config", configs: map[string]string{"blade-common.yaml": "Mode: dev", "ai-api.yaml": "Port: 9999"}, source: "Name: ai-api"},
		{name: "invalid yaml", configs: map[string]string{"blade-common.yaml": "Mode: dev"}, source: "Name: ["},
		{name: "empty yaml", configs: map[string]string{"blade-common.yaml": "Mode: dev"}},
		{name: "read failure", configs: map[string]string{}, source: "Name: ai-api", readErr: errors.New("password=<REDACTED>")},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &memoryConfigPublisher{configs: test.configs, readError: test.readErr}
			if _, err := publishMissingConfig(context.Background(), client, nc, test.source, false, false); err == nil {
				t.Fatal("无效配置或读取失败时必须拒绝发布")
			} else if strings.Contains(err.Error(), "password=") {
				t.Fatal("禁止输出客户端错误中的凭据")
			}
			if len(client.published) != 0 {
				t.Fatal("保护检查失败时不应发布")
			}
		})
	}
}

func TestPublishConfigVerifiesWrite(t *testing.T) {
	nc := pkgconfig.NacosConfig{DataID: "ai-api.yaml", Group: pkgconfig.DefaultGroup}
	for _, client := range []*memoryConfigPublisher{
		{configs: map[string]string{}, writeFail: true},
		{configs: map[string]string{}, staleRead: true},
	} {
		if _, err := publishMissingConfig(context.Background(), client, nc, "Name: ai-api", false, false); err == nil {
			t.Fatal("发布失败或回读不一致不得报告成功")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	client := &memoryConfigPublisher{configs: map[string]string{}}
	if _, err := publishMissingConfig(ctx, client, nc, "Name: ai-api", false, false); !errors.Is(err, context.Canceled) || len(client.published) != 0 {
		t.Fatal("上下文取消后不得发布")
	}
}

func TestPublishConfigWaitsForReadVisibility(t *testing.T) {
	nc := pkgconfig.NacosConfig{DataID: "ai-api.yaml", Group: pkgconfig.DefaultGroup}
	client := &memoryConfigPublisher{configs: map[string]string{}, readLag: 2}
	created, err := publishMissingConfig(context.Background(), client, nc, "Name: ai-api", false, false)
	if err != nil || !created || len(client.published) != 1 {
		t.Fatalf("Nacos 发布后的短暂不可见不应误报失败或重复发布：created=%t writes=%d err=%v", created, len(client.published), err)
	}
}

func TestResolvePublishConfigWithProfileAndNamespace(t *testing.T) {
	dir := t.TempDir()
	bootstrap := filepath.Join(dir, "bootstrap-dev.yaml")
	if err := os.WriteFile(bootstrap, []byte("Profile: dev\nNacos:\n  ServerConfigs:\n    - IPAddr: 127.0.0.1\n      Port: 8848\n  ClientConfig:\n    NamespaceID: dev-go\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(pkgconfig.EnvAppEnv, "")
	nc, err := pkgconfig.ReadNacosBootstrap(bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	if nc.ClientConfig.NamespaceID != "dev-go" || nc.EffectiveProfile() != pkgconfig.ProfileDev {
		t.Fatalf("引导解析异常: %+v", nc)
	}
	for _, src := range []string{"blade-common.yaml", "blade-common-dev.yaml"} {
		resolved, err := resolvePublishConfig(nc, filepath.Join(dir, src))
		if err != nil || resolved.DataID != src || len(resolved.SharedConfigs) != 0 {
			t.Fatalf("公共配置 %s 解析异常: resolved=%+v err=%v", src, resolved, err)
		}
	}
	resolved, err := resolvePublishConfig(nc, filepath.Join(dir, "gateway-api-dev.yaml"))
	if err != nil || resolved.DataID != "gateway-api-dev.yaml" || len(resolved.SharedConfigs) != 1 || resolved.SharedConfigs[0] != "blade-common-dev.yaml" {
		t.Fatalf("服务后缀配置解析异常: resolved=%+v err=%v", resolved, err)
	}
	for _, bad := range []string{"gateway-api-prod.yaml", "blade-common-prod.yaml", "gateway-api.yaml", "-api-dev.yaml"} {
		if _, err := resolvePublishConfig(nc, filepath.Join(dir, bad)); err == nil {
			t.Fatalf("不匹配环境后缀的文件 %s 应被拒绝", bad)
		}
	}
	autoNS := filepath.Join(dir, "bootstrap-auto.yaml")
	if err := os.WriteFile(autoNS, []byte("Nacos:\n  ServerConfigs:\n    - IPAddr: 127.0.0.1\n      Port: 8848\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(pkgconfig.EnvAppEnv, "test")
	ncTest, err := pkgconfig.ReadNacosBootstrap(autoNS)
	if err != nil {
		t.Fatal(err)
	}
	if ncTest.EffectiveProfile() != pkgconfig.ProfileTest || ncTest.ClientConfig.NamespaceID != pkgconfig.ProfileTest {
		t.Fatalf("APP_ENV=test 应自动补齐 NamespaceID=test，得到 %+v", ncTest)
	}
	resolvedTest, err := resolvePublishConfig(ncTest, filepath.Join(dir, "auth-api-test.yaml"))
	if err != nil || resolvedTest.SharedConfigs[0] != "blade-common-test.yaml" {
		t.Fatalf("test 环境服务发布解析异常: resolved=%+v err=%v", resolvedTest, err)
	}
}

func TestEnsureTargetNamespace(t *testing.T) {
	var exists bool
	var postCount int
	var seenDesc string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			_ = json.NewEncoder(w).Encode(map[string]string{"accessToken": "tok"})
		case "/nacos/v3/admin/core/namespace":
			if r.Method == http.MethodGet {
				if exists {
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"namespace": "prod"}})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"code": nacosv3.CodeResourceNotFound, "data": nil})
				return
			}
			postCount++
			_ = r.ParseForm()
			seenDesc = r.FormValue("namespaceDesc")
			exists = true
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.ParseUint(u.Port(), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	nc := pkgconfig.NacosConfig{
		Profile: pkgconfig.ProfileDev,
		ServerConfigs: []pkgconfig.ServerConfig{{
			Scheme: u.Scheme, IPAddr: u.Hostname(), Port: port, ContextPath: "/nacos",
		}},
		ClientConfig: pkgconfig.ClientConfig{NamespaceID: "prod", Username: "nacos", Password: "secret"},
	}

	if err := ensureTargetNamespace(t.Context(), nc); err != nil {
		t.Fatalf("首次创建命名空间失败: %v", err)
	}
	if postCount != 1 || seenDesc != "go-blade dev environment" {
		t.Fatalf("首次创建参数异常: postCount=%d desc=%q", postCount, seenDesc)
	}
	// 再次执行应幂等跳过创建请求
	if err := ensureTargetNamespace(t.Context(), nc); err != nil {
		t.Fatalf("幂等重跑命名空间检查失败: %v", err)
	}
	if postCount != 1 {
		t.Fatalf("已存在命名空间不应重复创建，实际 postCount=%d", postCount)
	}
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("创建目录失败 %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("写入文件失败 %s: %v", path, err)
	}
}

func createTestBootstrap(t *testing.T, profile, namespace string) string {
	t.Helper()
	t.Setenv(pkgconfig.EnvAppEnv, "")
	path := filepath.Join(t.TempDir(), "bootstrap-"+profile+".yaml")
	writeTestFile(t, path,
		"Profile: "+profile+"\nNacos:\n  ServerConfigs:\n    - IPAddr: 127.0.0.1\n      Port: 8848\n  ClientConfig:\n    NamespaceID: "+namespace+"\n")
	return path
}

func createTestTemplateRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	writeTestFile(t, filepath.Join(root, "base", "blade-common.yaml"), "Mode: dev\nLogging:\n  Format: json\n")
	writeTestFile(t, filepath.Join(root, "base", "system-api.yaml"), "Name: system-api\nPort: 8889\n")
	writeTestFile(t, filepath.Join(root, "base", "ai-api.yaml"), "Name: ai-api\nPort: 8892\n")
	writeTestFile(t, filepath.Join(root, "base", "auth-api.yaml"), "Name: auth-api\nPort: 8888\nAuth:\n  AccessExpire: 3600\n  RefreshExpire: 86400\n")
	writeTestFile(t, filepath.Join(root, "overlays", "dev", "blade-common.yaml"), "Mode: dev\nTelemetry:\n  Batcher: jaeger\n")
	writeTestFile(t, filepath.Join(root, "overlays", "dev", "auth-api.yaml"), "Auth:\n  AccessExpire: 7200\n")
	writeTestFile(t, filepath.Join(root, "overlays", "compose", "blade-common.yaml"), "Mode: dev\nRedis:\n  Host: blade-redis:6379\n")
	writeTestFile(t, filepath.Join(root, "overlays", "prod", "blade-common.yaml"), "Mode: pro\nLogging:\n  Level: info\n")
	return root
}

func TestParsePublishOptionsValidation(t *testing.T) {
	validCases := [][]string{
		{"-f", "boot.yaml", "-source", "ai-api-dev.yaml"},
		{"-f", "boot.yaml", "-source", "ai-api-dev.yaml", "-check"},
		{"-f", "boot.yaml", "-source", "ai-api-dev.yaml", "-preserve-existing"},
		{"-f", "boot.yaml", "-dir", "deploy/nacos", "-env", "dev"},
		{"-f", "boot.yaml", "-dir", "deploy/nacos", "-env", "compose", "-service", "auth", "-check"},
		{"-f", "boot.yaml", "-dir", "deploy/nacos", "-env", "prod", "-preserve-existing"},
	}
	for _, args := range validCases {
		if _, err := parsePublishOptions(args); err != nil {
			t.Fatalf("合法参数 %v 不应报错: %v", args, err)
		}
	}

	invalidCases := [][]string{
		{"-source", "ai-api-dev.yaml"},
		{"-f", "boot.yaml"},
		{"-f", "boot.yaml", "-source", "a.yaml", "-dir", "d", "-env", "dev"},
		{"-f", "boot.yaml", "-source", "a.yaml", "-env", "dev"},
		{"-f", "boot.yaml", "-source", "a.yaml", "-service", "ai"},
		{"-f", "boot.yaml", "-dir", "deploy/nacos"},
		{"-f", "boot.yaml", "-dir", "deploy/nacos", "-env", "test"},
		{"-f", "boot.yaml", "-dir", "deploy/nacos", "-env", "dev", "-service", "ai-api"},
		{"-f", "boot.yaml", "-dir", "deploy/nacos", "-env", "dev", "-check", "-preserve-existing"},
		{"-f", "boot.yaml", "-dir", "deploy/nacos", "-env", "dev", "extra-arg"},
	}
	for _, args := range invalidCases {
		if _, err := parsePublishOptions(args); err == nil {
			t.Fatalf("非法参数 %v 必须被拒绝", args)
		}
	}
}

func TestBatchPublishOrderAndSingleClientReuse(t *testing.T) {
	root := createTestTemplateRoot(t)
	bootstrap := createTestBootstrap(t, "dev", "dev-go")
	client := &memoryConfigPublisher{configs: map[string]string{}}
	factoryCalls := 0
	factory := func(nc pkgconfig.NacosConfig) (closableConfigPublisher, error) {
		factoryCalls++
		return client, nil
	}

	opts := publishOptions{
		bootstrapPath: bootstrap,
		dirPath:       root,
		env:           "dev",
	}
	// 直接走 prepareBatchPublish + execute，避免真实访问 Nacos v3 命名空间接口
	nc, items, err := prepareBatchPublish(opts)
	if err != nil {
		t.Fatalf("prepareBatchPublish 失败: %v", err)
	}
	c, err := factory(nc)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseClient()
	if err := publishRenderedConfigs(t.Context(), c, nc, items, false, false); err != nil {
		t.Fatalf("批量发布失败: %v", err)
	}
	if factoryCalls != 1 {
		t.Fatalf("必须复用单个 Nacos 客户端，实际创建次数=%d", factoryCalls)
	}

	wantOrder := []string{
		"blade-common.yaml",
		"blade-common-dev.yaml",
		"ai-api-dev.yaml",
		"auth-api-dev.yaml",
		"system-api-dev.yaml",
	}
	if len(client.published) != len(wantOrder) {
		t.Fatalf("发布数量不符: got=%d want=%d", len(client.published), len(wantOrder))
	}
	for i, wantID := range wantOrder {
		if client.published[i].DataId != wantID {
			t.Fatalf("索引 %d 发布顺序错误: got=%q want=%q", i, client.published[i].DataId, wantID)
		}
		if client.published[i].Group != pkgconfig.DefaultGroup || client.published[i].Type != "yaml" {
			t.Fatalf("发布参数异常: %+v", client.published[i])
		}
	}
	if !strings.Contains(client.configs["auth-api-dev.yaml"], "AccessExpire: 7200") ||
		!strings.Contains(client.configs["auth-api-dev.yaml"], "RefreshExpire: 86400") {
		t.Fatalf("auth-api-dev.yaml 未正确深度合并 overlay: %s", client.configs["auth-api-dev.yaml"])
	}
}

func TestBatchPublishCheckSingleClientLifecycleAndDiffSummary(t *testing.T) {
	root := createTestTemplateRoot(t)
	bootstrap := createTestBootstrap(t, "dev", "dev-go")
	client := &memoryConfigPublisher{configs: map[string]string{
		"blade-common-dev.yaml": "Mode: dev\nTelemetry:\n  Batcher: jaeger\n",
		"ai-api-dev.yaml":       "Name: ai-api\r\nPort: 8892\r\n",
		"auth-api-dev.yaml":     "Name: auth-api\nPort: 9999\n",
		"system-api-dev.yaml":   "Name: system-api\nPort: 8889\n",
	}}
	factoryCalls := 0
	factory := func(nc pkgconfig.NacosConfig) (closableConfigPublisher, error) {
		factoryCalls++
		return client, nil
	}

	err := runPublisherWithOptions(t.Context(), publishOptions{
		bootstrapPath: bootstrap,
		dirPath:       root,
		env:           "dev",
		checkOnly:     true,
	}, factory)
	if err == nil {
		t.Fatal("-check 发现缺失与差异时应报错")
	}
	if factoryCalls != 1 || client.closeCount != 1 {
		t.Fatalf("应仅创建并关闭 1 次客户端: factory=%d close=%d", factoryCalls, client.closeCount)
	}
	if len(client.published) != 0 {
		t.Fatal("-check 模式严禁写入配置")
	}
	msg := err.Error()
	if !strings.Contains(msg, "blade-common.yaml") || !strings.Contains(msg, "auth-api-dev.yaml") {
		t.Fatalf("-check 应汇总报告所有缺失/差异项，实际: %s", msg)
	}
	if strings.Contains(msg, "ai-api-dev.yaml") || strings.Contains(msg, "system-api-dev.yaml") {
		t.Fatalf("-check 不应误报一致项（含 CRLF 差异），实际: %s", msg)
	}
}

func TestBatchPublishServiceFilter(t *testing.T) {
	root := createTestTemplateRoot(t)
	bootstrap := createTestBootstrap(t, "dev", "dev")

	nc, items, err := prepareBatchPublish(publishOptions{
		bootstrapPath: bootstrap,
		dirPath:       root,
		env:           "compose",
		service:       "auth",
	})
	if err != nil {
		t.Fatalf("compose -service auth 准备失败: %v", err)
	}
	if len(items) != 3 ||
		items[0].DataID != "blade-common.yaml" ||
		items[1].DataID != "blade-common-dev.yaml" ||
		items[2].DataID != "auth-api-dev.yaml" {
		t.Fatalf("定向筛选结果异常: %+v", items)
	}
	client := &memoryConfigPublisher{configs: map[string]string{}}
	if err := publishRenderedConfigs(t.Context(), client, nc, items, false, false); err != nil {
		t.Fatalf("定向发布失败: %v", err)
	}
	if len(client.published) != 3 {
		t.Fatalf("应仅发布 3 份配置，实际=%d", len(client.published))
	}

	if _, _, err := prepareBatchPublish(publishOptions{
		bootstrapPath: bootstrap,
		dirPath:       root,
		env:           "compose",
		service:       "vpn",
	}); err == nil {
		t.Fatal("不存在的服务应报错")
	}
}

func TestBatchPublishRejectsProfileMismatchAndLegacyBootstrap(t *testing.T) {
	root := createTestTemplateRoot(t)
	devBoot := createTestBootstrap(t, "dev", "dev")
	prodBoot := createTestBootstrap(t, "prod", "prod")

	for _, tc := range []struct {
		name string
		boot string
		env  string
	}{
		{"prod boot with dev env", prodBoot, "dev"},
		{"prod boot with compose env", prodBoot, "compose"},
		{"dev boot with prod env", devBoot, "prod"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			factoryCalled := false
			err := runPublisherWithOptions(t.Context(), publishOptions{
				bootstrapPath: tc.boot,
				dirPath:       root,
				env:           tc.env,
				checkOnly:     true,
			}, func(pkgconfig.NacosConfig) (closableConfigPublisher, error) {
				factoryCalled = true
				return &memoryConfigPublisher{configs: map[string]string{}}, nil
			})
			if err == nil || !strings.Contains(err.Error(), "不一致") {
				t.Fatalf("profile 不匹配应被拦截，实际: %v", err)
			}
			if factoryCalled {
				t.Fatal("profile 不匹配时不应建立 Nacos 连接")
			}
		})
	}

	legacyBoot := filepath.Join(t.TempDir(), "legacy.yaml")
	writeTestFile(t, legacyBoot,
		"Name: ai-api\nProfile: dev\nNacos:\n  DataID: ai-api-dev.yaml\n  ServerConfigs:\n    - IPAddr: 127.0.0.1\n      Port: 8848\n")
	if _, _, err := prepareBatchPublish(publishOptions{
		bootstrapPath: legacyBoot,
		dirPath:       root,
		env:           "dev",
	}); err == nil {
		t.Fatal("-dir 模式应拒绝绑定单服务 DataID 的引导文件")
	}
}

func TestBatchPublishBlocksForbiddenSecretsWithoutLeaking(t *testing.T) {
	const secretVal = "TOP_SECRET_INLINE_VALUE_123456"
	const nacosPass = "NACOS_ADMIN_PASS_789012"
	t.Setenv(pkgconfig.EnvNacosPassword, nacosPass)

	root := createTestTemplateRoot(t)
	bootstrap := createTestBootstrap(t, "prod", "prod")
	writeTestFile(t, filepath.Join(root, "base", "auth-api.yaml"),
		"Name: auth-api\nPort: 8888\nAuth:\n  AccessSecret: "+secretVal+"\nDB:\n  DSN: postgres://u:"+secretVal+"@db/x\n")

	factoryCalled := false
	err := runPublisherWithOptions(t.Context(), publishOptions{
		bootstrapPath: bootstrap,
		dirPath:       root,
		env:           "prod",
		checkOnly:     true,
	}, func(pkgconfig.NacosConfig) (closableConfigPublisher, error) {
		factoryCalled = true
		return &memoryConfigPublisher{configs: map[string]string{}}, nil
	})
	if err == nil {
		t.Fatal("包含敏感密钥的模板必须被阻断")
	}
	if factoryCalled {
		t.Fatal("零密钥检查失败后不应连接 Nacos")
	}
	msg := err.Error()
	if !strings.Contains(msg, "auth-api-prod.yaml") || !strings.Contains(msg, "Auth.AccessSecret") || !strings.Contains(msg, "DB.DSN") {
		t.Fatalf("报错应包含 DataID 与敏感键路径，实际: %s", msg)
	}
	if strings.Contains(msg, secretVal) || strings.Contains(msg, nacosPass) {
		t.Fatalf("报错严禁泄露密钥值或 NACOS_PASSWORD: %s", msg)
	}
}

func TestBatchPublishPreserveExistingBackfillsCommonLayer(t *testing.T) {
	root := createTestTemplateRoot(t)
	bootstrap := createTestBootstrap(t, "prod", "prod")

	nc, items, err := prepareBatchPublish(publishOptions{
		bootstrapPath: bootstrap,
		dirPath:       root,
		env:           "prod",
	})
	if err != nil {
		t.Fatalf("准备 prod 批量发布失败: %v", err)
	}
	const deployedCommonProd = "Mode: pro\nLogging:\n  Level: warn\n"
	const deployedAuthProd = "Name: auth-api\nPort: 9888\n"
	client := &memoryConfigPublisher{configs: map[string]string{
		"blade-common-prod.yaml": deployedCommonProd,
		"ai-api-prod.yaml":       "Name: ai-api\nPort: 8892\n",
		"auth-api-prod.yaml":     deployedAuthProd,
		"system-api-prod.yaml":   "Name: system-api\nPort: 8889\n",
	}}

	if err := publishRenderedConfigs(t.Context(), client, nc, items, false, true); err != nil {
		t.Fatalf("-preserve-existing 补发缺失 blade-common.yaml 失败: %v", err)
	}
	if len(client.published) != 1 || client.published[0].DataId != "blade-common.yaml" {
		t.Fatalf("应仅补发缺失的 blade-common.yaml，实际发布: %+v", client.published)
	}
	if client.configs["blade-common-prod.yaml"] != deployedCommonProd || client.configs["auth-api-prod.yaml"] != deployedAuthProd {
		t.Fatal("-preserve-existing 必须完整保留线上已有配置")
	}
}

func TestSinglePublishBlocksForbiddenSecretsWithoutLeaking(t *testing.T) {
	const secretVal = "TOP_SECRET_SINGLE_SOURCE_123456"
	const nacosPass = "NACOS_ADMIN_PASS_SINGLE_789012"
	t.Setenv(pkgconfig.EnvNacosPassword, nacosPass)

	bootstrap := createTestBootstrap(t, "prod", "prod")
	sourcePath := filepath.Join(t.TempDir(), "auth-api-prod.yaml")
	writeTestFile(t, sourcePath,
		"Name: auth-api\nPort: 8888\nAuth:\n  AccessSecret: "+secretVal+"\nDB:\n  DSN: postgres://u:"+secretVal+"@db/x\n")

	for _, checkOnly := range []bool{true, false} {
		name := "publish"
		if checkOnly {
			name = "check"
		}
		t.Run(name, func(t *testing.T) {
			factoryCalled := false
			err := runPublisherWithOptions(t.Context(), publishOptions{
				bootstrapPath: bootstrap,
				sourcePath:    sourcePath,
				checkOnly:     checkOnly,
			}, func(pkgconfig.NacosConfig) (closableConfigPublisher, error) {
				factoryCalled = true
				return &memoryConfigPublisher{configs: map[string]string{}}, nil
			})
			if err == nil {
				t.Fatal("-source 模式包含敏感密钥的配置必须被阻断")
			}
			if factoryCalled {
				t.Fatal("-source 零密钥检查失败后不应连接 Nacos")
			}
			msg := err.Error()
			if !strings.Contains(msg, "auth-api-prod.yaml") ||
				!strings.Contains(msg, pkgconfig.DefaultGroup) ||
				!strings.Contains(msg, "Auth.AccessSecret") ||
				!strings.Contains(msg, "DB.DSN") {
				t.Fatalf("报错应包含 DataID、Group 与敏感键路径，实际: %s", msg)
			}
			if strings.Contains(msg, secretVal) || strings.Contains(msg, nacosPass) {
				t.Fatalf("报错严禁泄露密钥值或 NACOS_PASSWORD: %s", msg)
			}
		})
	}
}

func TestSinglePublishAllowsCleanConfigInCheckMode(t *testing.T) {
	bootstrap := createTestBootstrap(t, "dev", "dev-go")
	sourcePath := filepath.Join(t.TempDir(), "ai-api-dev.yaml")
	const content = "Name: ai-api\nPort: 8892\n"
	writeTestFile(t, sourcePath, content)

	client := &memoryConfigPublisher{configs: map[string]string{
		"blade-common-dev.yaml": "Mode: dev\n",
		"ai-api-dev.yaml":       content,
	}}
	factoryCalls := 0
	err := runPublisherWithOptions(t.Context(), publishOptions{
		bootstrapPath: bootstrap,
		sourcePath:    sourcePath,
		checkOnly:     true,
	}, func(pkgconfig.NacosConfig) (closableConfigPublisher, error) {
		factoryCalls++
		return client, nil
	})
	if err != nil {
		t.Fatalf("-source 非敏感配置校验不应失败: %v", err)
	}
	if factoryCalls != 1 || client.closeCount != 1 {
		t.Fatalf("应创建并关闭 1 次客户端: factory=%d close=%d", factoryCalls, client.closeCount)
	}
	if len(client.published) != 0 {
		t.Fatal("-check 模式不应写入配置")
	}
}
