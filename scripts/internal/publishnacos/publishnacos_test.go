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
	configs   map[string]string
	published []vo.ConfigParam
	readError error
	writeFail bool
	staleRead bool
	readLag   int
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
