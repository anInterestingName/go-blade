package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"gopkg.in/yaml.v3"
)

func writeTemplateFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("创建目录失败 %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("写入文件失败 %s: %v", path, err)
	}
}

func buildFixtureNacosRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	// base/
	writeTemplateFile(t, filepath.Join(root, "base", "blade-common.yaml"), "Mode: dev\r\nLogging:\r\n  Format: json\r\n")
	writeTemplateFile(t, filepath.Join(root, "base", "system-api.yaml"), "Name: system-api\nPort: 8889\nLogRetentionCleanup:\n  Enabled: false\n")
	writeTemplateFile(t, filepath.Join(root, "base", "ai-api.yaml"), "Name: ai-api\r\nPort: 8892\r\n")
	writeTemplateFile(t, filepath.Join(root, "base", "auth-api.yaml"), "Name: auth-api\nPort: 8888\nAuth:\n  AccessExpire: 3600\n  RefreshExpire: 86400\n")

	// overlays/dev/
	writeTemplateFile(t, filepath.Join(root, "overlays", "dev", "blade-common.yaml"), "Mode: dev\nTelemetry:\n  Batcher: jaeger\n")
	writeTemplateFile(t, filepath.Join(root, "overlays", "dev", "auth-api.yaml"), "auth:\n  accessExpire: 7200\n")

	// overlays/compose/
	writeTemplateFile(t, filepath.Join(root, "overlays", "compose", "blade-common.yaml"), "Mode: dev\nRedis:\n  Host: blade-redis:6379\n")

	// overlays/prod/
	writeTemplateFile(t, filepath.Join(root, "overlays", "prod", "blade-common.yaml"), "Mode: pro\nLogging:\n  Level: info\n")
	writeTemplateFile(t, filepath.Join(root, "overlays", "prod", "auth-api.yaml"), "Auth:\n  AccessExpire: 1800\n")
	return root
}

func TestExpectedProfileForEnv(t *testing.T) {
	cases := []struct {
		env  string
		want string
		ok   bool
	}{
		{env: "dev", want: ProfileDev, ok: true},
		{env: " DEV ", want: ProfileDev, ok: true},
		{env: "compose", want: ProfileDev, ok: true},
		{env: "prod", want: ProfileProd, ok: true},
		{env: "Prod", want: ProfileProd, ok: true},
		{env: "", ok: false},
		{env: "test", ok: false},
		{env: "staging", ok: false},
		{env: "local", ok: false},
	}
	for _, tc := range cases {
		got, err := ExpectedProfileForEnv(tc.env)
		if tc.ok {
			if err != nil || got != tc.want {
				t.Errorf("ExpectedProfileForEnv(%q) = (%q, %v), 期望 (%q, nil)", tc.env, got, err, tc.want)
			}
		} else if err == nil {
			t.Errorf("ExpectedProfileForEnv(%q) 期望报错，实际返回 %q", tc.env, got)
		}
	}
}

func TestRenderNacosTemplates_ThreeEnvsAndMerge(t *testing.T) {
	root := buildFixtureNacosRoot(t)

	// 1. dev 环境：验证顺序、LF 换行、无 overlay 透传与有 overlay 深度合并
	devItems, err := RenderNacosTemplates(root, "dev", "dev")
	if err != nil {
		t.Fatalf("dev 渲染失败: %v", err)
	}
	wantDevOrder := []string{
		"blade-common.yaml",
		"blade-common-dev.yaml",
		"ai-api-dev.yaml",
		"auth-api-dev.yaml",
		"system-api-dev.yaml",
	}
	if len(devItems) != len(wantDevOrder) {
		t.Fatalf("dev 渲染数量不符: got=%d want=%d", len(devItems), len(wantDevOrder))
	}
	for i, wantID := range wantDevOrder {
		item := devItems[i]
		if item.DataID != wantID {
			t.Fatalf("索引 %d DataID = %q, 期望 %q", i, item.DataID, wantID)
		}
		if item.Env != "dev" || item.Profile != ProfileDev {
			t.Fatalf("元数据异常: %+v", item)
		}
		if strings.Contains(item.Content, "\r") || !strings.HasSuffix(item.Content, "\n") || strings.HasSuffix(item.Content, "\n\n") {
			t.Fatalf("%s 未规范化为 LF 单换行结尾: %q", item.DataID, item.Content)
		}
	}
	if devItems[0].Service != "" || len(devItems[0].SharedConfigs) != 0 || devItems[0].HasOverlay {
		t.Fatalf("blade-common.yaml 属性异常: %+v", devItems[0])
	}
	if devItems[1].Service != "" || len(devItems[1].SharedConfigs) != 0 || !devItems[1].HasOverlay {
		t.Fatalf("blade-common-dev.yaml 属性异常: %+v", devItems[1])
	}
	wantShared := []string{"blade-common.yaml", "blade-common-dev.yaml"}
	if devItems[2].Service != "ai" || devItems[2].HasOverlay || !reflect.DeepEqual(devItems[2].SharedConfigs, wantShared) {
		t.Fatalf("ai-api-dev.yaml 属性异常: %+v", devItems[2])
	}
	if !devItems[3].HasOverlay || devItems[3].Service != "auth" {
		t.Fatalf("auth-api-dev.yaml 应标记 HasOverlay=true: %+v", devItems[3])
	}
	var mergedAuth map[string]any
	if err := yaml.Unmarshal([]byte(devItems[3].Content), &mergedAuth); err != nil {
		t.Fatalf("解析合成后的 auth 配置失败: %v", err)
	}
	authMap, _ := toStringAnyMap(mergedAuth["Auth"])
	if authMap["AccessExpire"] != nil {
		t.Fatalf("大小写无关合并后不应残留重复键 Auth.AccessExpire: %+v", authMap)
	}
	if authMap["accessExpire"] != 7200 {
		t.Fatalf("overlay 应覆盖 accessExpire=7200，实际: %+v", authMap)
	}
	if authMap["RefreshExpire"] != 86400 {
		t.Fatalf("overlay 合并应保留未覆盖的 RefreshExpire=86400，实际: %+v", authMap)
	}
	if mergedAuth["Port"] != 8888 {
		t.Fatalf("overlay 合并应保留基线 Port=8888，实际: %+v", mergedAuth)
	}

	// 2. compose 环境：profile 自动映射为 dev，且 0 服务 overlay 透传
	composeItems, err := RenderNacosTemplates(root, "compose", "")
	if err != nil {
		t.Fatalf("compose 渲染失败: %v", err)
	}
	if composeItems[1].DataID != "blade-common-dev.yaml" || composeItems[2].DataID != "ai-api-dev.yaml" {
		t.Fatalf("compose 应映射到 dev profile: %+v", composeItems)
	}
	for _, item := range composeItems[2:] {
		if item.Env != "compose" || item.Profile != ProfileDev || item.HasOverlay {
			t.Fatalf("compose 服务项异常: %+v", item)
		}
	}

	// 3. prod 环境：profile 映射为 prod
	prodItems, err := RenderNacosTemplates(root, "prod", "prod")
	if err != nil {
		t.Fatalf("prod 渲染失败: %v", err)
	}
	if prodItems[1].DataID != "blade-common-prod.yaml" || prodItems[3].DataID != "auth-api-prod.yaml" || !prodItems[3].HasOverlay {
		t.Fatalf("prod 渲染异常: %+v", prodItems)
	}
	wantProdShared := []string{"blade-common.yaml", "blade-common-prod.yaml"}
	if !reflect.DeepEqual(prodItems[2].SharedConfigs, wantProdShared) {
		t.Fatalf("prod SharedConfigs 异常: %+v", prodItems[2].SharedConfigs)
	}
}

func TestRenderServiceNacosConfig(t *testing.T) {
	root := buildFixtureNacosRoot(t)

	authItem, err := RenderServiceNacosConfig(root, "prod", "prod", "auth")
	if err != nil {
		t.Fatalf("渲染 auth 失败: %v", err)
	}
	if authItem.DataID != "auth-api-prod.yaml" || !authItem.HasOverlay || authItem.Service != "auth" {
		t.Fatalf("返回结果异常: %+v", authItem)
	}
	aiItem, err := RenderServiceNacosConfig(root, "prod", "", "ai")
	if err != nil || aiItem.HasOverlay || aiItem.DataID != "ai-api-prod.yaml" {
		t.Fatalf("无 overlay 服务渲染异常: %+v err=%v", aiItem, err)
	}
	if _, err := RenderServiceNacosConfig(root, "prod", "prod", "auth-api"); err == nil {
		t.Fatal("非法服务名 auth-api 应被拒绝")
	}
	if _, err := RenderServiceNacosConfig(root, "prod", "prod", "vpn"); err == nil {
		t.Fatal("不存在的服务名 vpn 应返回错误")
	}
}

func TestRenderNacosTemplates_FailClosed(t *testing.T) {
	t.Run("env 与 profile 不匹配", func(t *testing.T) {
		root := buildFixtureNacosRoot(t)
		for _, tc := range [][2]string{
			{"dev", "prod"},
			{"compose", "prod"},
			{"prod", "dev"},
			{"dev", "test"},
			{"dev", "invalid"},
			{"unknown", ""},
		} {
			if _, err := RenderNacosTemplates(root, tc[0], tc[1]); err == nil {
				t.Fatalf("env=%q profile=%q 应报错", tc[0], tc[1])
			}
		}
	})

	t.Run("缺少 base/blade-common.yaml", func(t *testing.T) {
		root := buildFixtureNacosRoot(t)
		_ = os.Remove(filepath.Join(root, "base", "blade-common.yaml"))
		if _, err := RenderNacosTemplates(root, "dev", "dev"); err == nil {
			t.Fatal("缺少 base/blade-common.yaml 必须报错")
		}
	})

	t.Run("缺少 overlays/dev/blade-common.yaml", func(t *testing.T) {
		root := buildFixtureNacosRoot(t)
		_ = os.Remove(filepath.Join(root, "overlays", "dev", "blade-common.yaml"))
		if _, err := RenderNacosTemplates(root, "dev", "dev"); err == nil {
			t.Fatal("缺少 overlays/dev/blade-common.yaml 必须报错")
		}
	})

	t.Run("孤儿 overlay 文件", func(t *testing.T) {
		root := buildFixtureNacosRoot(t)
		writeTemplateFile(t, filepath.Join(root, "overlays", "dev", "ghost-api.yaml"), "Port: 9999\n")
		if _, err := RenderNacosTemplates(root, "dev", "dev"); err == nil || !strings.Contains(err.Error(), "孤儿") {
			t.Fatalf("孤儿 overlay 必须报错，实际: %v", err)
		}
	})

	t.Run("base 包含非法或未知文件", func(t *testing.T) {
		for _, name := range []string{"README.md", "ai-api-dev.yaml", "Bad-api.yaml", "foo-api-api.yaml"} {
			root := buildFixtureNacosRoot(t)
			writeTemplateFile(t, filepath.Join(root, "base", name), "A: 1\n")
			if _, err := RenderNacosTemplates(root, "dev", "dev"); err == nil {
				t.Fatalf("base/%s 应被拒绝", name)
			}
		}
	})

	t.Run("base 包含子目录", func(t *testing.T) {
		root := buildFixtureNacosRoot(t)
		_ = os.MkdirAll(filepath.Join(root, "base", "nested"), 0o755)
		if _, err := RenderNacosTemplates(root, "dev", "dev"); err == nil {
			t.Fatal("base 子目录应被拒绝")
		}
	})

	t.Run("overlays 包含未知文件", func(t *testing.T) {
		root := buildFixtureNacosRoot(t)
		writeTemplateFile(t, filepath.Join(root, "overlays", "dev", "extra.txt"), "A: 1\n")
		if _, err := RenderNacosTemplates(root, "dev", "dev"); err == nil {
			t.Fatal("overlays/dev 未知文件应被拒绝")
		}
	})

	t.Run("空文件与非法 YAML", func(t *testing.T) {
		for _, bad := range []string{
			"",
			"   \n# only comment\n",
			"{}",
			"- a\n- b\n",
			"scalar\n",
			"Name: [broken\n",
			"A: 1\n---\nB: 2\n",
			string([]byte{0xff, 0xfe}),
		} {
			root := buildFixtureNacosRoot(t)
			writeTemplateFile(t, filepath.Join(root, "base", "ai-api.yaml"), bad)
			if _, err := RenderNacosTemplates(root, "dev", "dev"); err == nil {
				t.Fatalf("非法模板内容 %q 应被拒绝", bad)
			}
		}
	})

	t.Run("空根目录", func(t *testing.T) {
		if _, err := RenderNacosTemplates("", "dev", "dev"); err == nil {
			t.Fatal("空 nacosRoot 应被拒绝")
		}
	})
}

func TestRenderServiceNacosMemoryClient(t *testing.T) {
	root := buildFixtureNacosRoot(t)

	client, item, err := RenderServiceNacosMemoryClient(root, "prod", "prod", "auth")
	if err != nil {
		t.Fatalf("构建 auth 内存客户端失败: %v", err)
	}
	if item.DataID != "auth-api-prod.yaml" || item.Service != "auth" || !item.HasOverlay {
		t.Fatalf("返回的服务配置元数据异常: %+v", item)
	}
	wantShared := []string{"blade-common.yaml", "blade-common-prod.yaml"}
	if !reflect.DeepEqual(item.SharedConfigs, wantShared) {
		t.Fatalf("SharedConfigs = %v, 期望 %v", item.SharedConfigs, wantShared)
	}
	for _, id := range []string{"blade-common.yaml", "blade-common-prod.yaml", "auth-api-prod.yaml"} {
		content, getErr := client.GetConfig(vo.ConfigParam{Group: DefaultGroup, DataId: id})
		if getErr != nil || strings.TrimSpace(content) == "" {
			t.Fatalf("期望内存客户端包含 %s:%s，实际 err=%v content=%q", DefaultGroup, id, getErr, content)
		}
	}
	if _, getErr := client.GetConfig(vo.ConfigParam{Group: DefaultGroup, DataId: "ai-api-prod.yaml"}); getErr == nil {
		t.Fatal("内存客户端不应包含其他服务的配置 ai-api-prod.yaml")
	}

	if _, _, err := RenderServiceNacosMemoryClient(root, "prod", "prod", "auth-api"); err == nil {
		t.Fatal("非法服务名 auth-api 应被拒绝")
	}
	if _, _, err := RenderServiceNacosMemoryClient(root, "prod", "prod", "vpn"); err == nil {
		t.Fatal("不存在的服务名 vpn 应返回错误")
	}
	if _, _, err := RenderServiceNacosMemoryClient(root, "prod", "dev", "auth"); err == nil {
		t.Fatal("env 与 profile 不匹配应返回错误")
	}
}

func TestFindForbiddenNacosSecretKeys(t *testing.T) {
	const sentinel = "ULTRA_SECRET_VALUE_SHOULD_NEVER_APPEAR_98765"

	// 1. 全部 16 个敏感键（覆盖不同大小写、嵌套与非空 map/sequence/标量）
	allSecrets := []struct {
		name string
		yaml string
		want []string
	}{
		{"DSN", "DB:\n  DSN: " + sentinel + "\n", []string{"DB.DSN"}},
		{"pass lowercase", "redis:\n  pass: " + sentinel + "\n", []string{"redis.pass"}},
		{"PASSWORD uppercase", "Email:\n  PASSWORD: " + sentinel + "\n", []string{"Email.PASSWORD"}},
		{"AccessSecret", "Auth:\n  AccessSecret: " + sentinel + "\n", []string{"Auth.AccessSecret"}},
		{"AccessKey", "OSS:\n  AccessKey: " + sentinel + "\n", []string{"OSS.AccessKey"}},
		{"ClientSecretKey", "Auth:\n  ClientSecretKey: " + sentinel + "\n", []string{"Auth.ClientSecretKey"}},
		{"CSRFSecret", "BrowserSession:\n  CSRFSecret: " + sentinel + "\n", []string{"BrowserSession.CSRFSecret"}},
		{"CryptoMasterKey", "Security:\n  CryptoMasterKey: " + sentinel + "\n", []string{"Security.CryptoMasterKey"}},
		{"HMACSecret", "Email:\n  HMACSecret: " + sentinel + "\n", []string{"Email.HMACSecret"}},
		{"CardKeys non-empty map", "CardKeys:\n  v1: " + sentinel + "\n", []string{"CardKeys"}},
		{"CardHashKey", "Card:\n  cardHashKey: " + sentinel + "\n", []string{"Card.cardHashKey"}},
		{"Mail.Keyring non-empty map", "Mail:\n  Keyring:\n    active: v1\n    keys:\n      v1: " + sentinel + "\n", []string{"Mail.Keyring"}},
		{"Webhook.Keys non-empty map", "Webhook:\n  Keys:\n    k1: " + sentinel + "\n", []string{"Webhook.Keys"}},
		{"KeyringJSON", "PanelStore:\n  KeyringJSON: " + sentinel + "\n", []string{"PanelStore.KeyringJSON"}},
		{"PaymentKeyring non-empty map", "PaymentKeyring:\n  active: v1\n", []string{"PaymentKeyring"}},
		{"SecretKey", "OSS:\n  secretKey: " + sentinel + "\n", []string{"OSS.secretKey"}},
		{"numeric password", "Redis:\n  Pass: 123456\n", []string{"Redis.Pass"}},
		{"quoted null string", "Redis:\n  Pass: \"null\"\n", []string{"Redis.Pass"}},
		{"sequence nested secret", "Endpoints:\n  - Password: " + sentinel + "\n", []string{"Endpoints[0].Password"}},
		{"yaml alias secret", "Anchor: &s " + sentinel + "\nAuth:\n  AccessSecret: *s\n", []string{"Auth.AccessSecret"}},
		{"sorted multiple paths", "PanelStore:\n  KeyringJSON: " + sentinel + "\nDB:\n  DSN: " + sentinel + "\nAuth:\n  AccessSecret: " + sentinel + "\nCardKeys:\n  k1: " + sentinel + "\n",
			[]string{"Auth.AccessSecret", "CardKeys", "DB.DSN", "PanelStore.KeyringJSON"}},
	}
	for _, tc := range allSecrets {
		t.Run(tc.name, func(t *testing.T) {
			got, err := FindForbiddenNacosSecretKeys(tc.yaml)
			if err != nil {
				t.Fatalf("意外报错: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got=%v want=%v", got, tc.want)
			}
			for _, p := range got {
				if strings.Contains(p, sentinel) {
					t.Fatalf("返回路径泄露了敏感值: %q", p)
				}
			}
		})
	}

	// 2. 空值、空 map、空序列、null 及非敏感相似键全部放行
	safeYAML := `
Mode: dev
RPCSecurityGroup: BLADE_RPC
CardKeyringFile: /app/keyring/card-keyring.yaml
KeyringFile: /app/keyring/mail-keyring.yaml
PaymentKeyringFile: /app/keyring/payment-keyring.yaml
Mail:
  Keyring: {}
Webhook:
  Keys: []
OSS:
  AccessKey: ""
PanelStore:
  KeyFile: /app/secrets/panel-keyring.json
  KeyringJSON: ""
Redis:
  KeyPrefix: "blade:"
  Pass: "   "
DB:
  DSN: null
Email:
  Password: ~
  HMACSecret:
CardKeys: {}
PaymentKeyring: []
`
	if got, err := FindForbiddenNacosSecretKeys(safeYAML); err != nil || len(got) != 0 {
		t.Fatalf("合法非敏感或空值配置不应被拦截: got=%v err=%v", got, err)
	}

	// 3. 空内容放行
	if got, err := FindForbiddenNacosSecretKeys("   \n"); err != nil || len(got) != 0 {
		t.Fatalf("空 YAML 不应报错或命中: got=%v err=%v", got, err)
	}

	// 4. 非法 YAML 与多文档 YAML 报错且不泄露值
	for _, bad := range []string{
		"Password: [" + sentinel,
		"Password: " + sentinel + "\n---\nB: 1\n",
	} {
		_, err := FindForbiddenNacosSecretKeys(bad)
		if err == nil {
			t.Fatalf("非法 YAML 必须报错: %q", bad)
		}
		if strings.Contains(err.Error(), sentinel) {
			t.Fatalf("错误消息泄露敏感值: %v", err)
		}
	}

	// 5. 超深嵌套（>16 层）与深层 alias 链必须 Fail-Closed 报错且不泄露敏感值
	var deepNest strings.Builder
	for i := 0; i <= maxYAMLScanDepth+2; i++ {
		deepNest.WriteString(strings.Repeat("  ", i))
		deepNest.WriteString("L:\n")
	}
	deepNest.WriteString(strings.Repeat("  ", maxYAMLScanDepth+3))
	deepNest.WriteString("Password: " + sentinel + "\n")

	// yaml.v3 不允许对纯标量别名再打锚点形成直接 alias->alias 链，但嵌套映射别名链会在 AST 中逐跳展开。
	var deepAliasDAG strings.Builder
	deepAliasDAG.WriteString("r0: &r0\n  v: " + sentinel + "\n")
	for i := 1; i <= maxYAMLScanDepth+2; i++ {
		fmt.Fprintf(&deepAliasDAG, "r%d: &r%d\n  n: *r%d\n", i, i, i-1)
	}
	deepAliasDAG.WriteString(fmt.Sprintf("Root:\n  Ref: *r%d\n", maxYAMLScanDepth+2))

	for _, tc := range []struct {
		name string
		yaml string
	}{
		{"deep nested mapping", deepNest.String()},
		{"deep alias mapping chain", deepAliasDAG.String()},
		{"cyclic alias", "self: &self\n  child: *self\n"},
	} {
		t.Run("depth_fail_closed/"+tc.name, func(t *testing.T) {
			_, err := FindForbiddenNacosSecretKeys(tc.yaml)
			if err == nil {
				t.Fatalf("超深结构必须 Fail-Closed 报错")
			}
			if !strings.Contains(err.Error(), "深度超过安全上限") {
				t.Fatalf("错误消息不符合预期: %v", err)
			}
			if strings.Contains(err.Error(), sentinel) {
				t.Fatalf("错误消息泄露敏感值: %v", err)
			}
		})
	}

	t.Run("depth_fail_closed/isNonEmptyYAMLValue_alias_chain", func(t *testing.T) {
		leaf := &yaml.Node{Kind: yaml.ScalarNode, Value: sentinel}
		cur := leaf
		for i := 0; i <= maxYAMLScanDepth+1; i++ {
			cur = &yaml.Node{Kind: yaml.AliasNode, Alias: cur}
		}
		nonEmpty, err := isNonEmptyYAMLValue(cur, 0)
		if nonEmpty || err == nil || !strings.Contains(err.Error(), "深度超过安全上限") {
			t.Fatalf("isNonEmptyYAMLValue 超深别名链应 Fail-Closed 报错，实际 nonEmpty=%v err=%v", nonEmpty, err)
		}
		if strings.Contains(err.Error(), sentinel) {
			t.Fatalf("错误消息泄露敏感值: %v", err)
		}
	})
}
