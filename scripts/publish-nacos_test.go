// Package main 验证 Nacos 配置补发的缺失检查、依赖保护及覆盖保护。
package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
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
