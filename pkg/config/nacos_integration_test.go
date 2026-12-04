//go:build integration

package config

import (
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// TestIntegrationServiceBootstrap 验证真实 Nacos 的合并、精确定位和删除后不回退。
func TestIntegrationServiceBootstrap(t *testing.T) {
	address := os.Getenv("BLADE_TEST_NACOS_ADDR")
	if address == "" {
		t.Skip("BLADE_TEST_NACOS_ADDR must name a disposable Nacos instance")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	group := fmt.Sprintf("BLADE_TEST_%d", time.Now().UnixNano())
	bootstrap := fmt.Sprintf(`Nacos:
  ServerConfigs:
    - IPAddr: %q
      Port: %s
  Group: %q
`, host, port, group)
	if namespace := os.Getenv("BLADE_TEST_NACOS_NAMESPACE"); namespace != "" {
		bootstrap += fmt.Sprintf("  ClientConfig:\n    NamespaceID: %q\n", namespace)
	}
	file := writeServiceConfig(t, bootstrap)
	nc, err := readServiceBootstrap(file, "test")
	if err != nil {
		t.Fatal(err)
	}
	client, err := CreateNacosClient(nc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseClient)
	for id, content := range map[string]string{SharedProfileDataID(nc.EffectiveProfile()): "Port: 8888\n", nc.DataID: "Name: test-api\nPort: 9090\n"} {
		param := vo.ConfigParam{Group: group, DataId: id, Content: content, Type: "yaml"}
		if published, err := client.PublishConfig(param); err != nil || !published {
			t.Fatalf("publish %s: %v", id, err)
		}
		t.Cleanup(func() { _, _ = client.DeleteConfig(param) })
		deadline := time.Now().Add(8 * time.Second)
		for {
			value, err := client.GetConfig(vo.ConfigParam{Group: group, DataId: id})
			if err == nil && value == content {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("配置 %s 发布后回读超时", id)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	var target TestAppConfig
	if err := loadService(t.Context(), file, "nacos", "test", &target); err != nil || target.Port != 9090 {
		t.Fatalf("service configuration not loaded: %v", err)
	}
	if deleted, err := client.DeleteConfig(vo.ConfigParam{Group: group, DataId: nc.DataID}); err != nil || !deleted {
		t.Fatalf("delete test configuration: %v", err)
	}
	if err := loadService(t.Context(), file, "nacos", "test", &TestAppConfig{}); err == nil || !strings.Contains(err.Error(), nc.DataID) {
		t.Fatalf("deleted config must not fall back: %v", err)
	}
}
