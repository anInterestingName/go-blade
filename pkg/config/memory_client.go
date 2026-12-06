package config

import (
	"fmt"

	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// MemoryNacosClient 是基于内存映射的 NacosClient 实现，用于在不连接真实 Nacos Server 的单元测试中
// 加载并验证各微服务的分层 YAML 配置集。
type MemoryNacosClient struct {
	configs map[string]string
}

// NewMemoryNacosClient 根据 `"group:dataId"` -> YAML 内容的映射构造内存配置客户端。
func NewMemoryNacosClient(configs map[string]string) *MemoryNacosClient {
	copied := make(map[string]string, len(configs))
	for k, v := range configs {
		copied[k] = v
	}
	return &MemoryNacosClient{configs: copied}
}

// GetConfig 按 Group 与 DataId 读取内存中的配置文本。
func (m *MemoryNacosClient) GetConfig(param vo.ConfigParam) (string, error) {
	if m == nil {
		return "", fmt.Errorf("config not found for %s:%s", param.Group, param.DataId)
	}
	key := param.Group + ":" + param.DataId
	val, ok := m.configs[key]
	if !ok {
		return "", fmt.Errorf("config not found for %s", key)
	}
	return val, nil
}

// ListenConfig 空实现，满足 NacosClient 接口。
func (m *MemoryNacosClient) ListenConfig(vo.ConfigParam) error {
	return nil
}

// CancelListenConfig 空实现，满足 NacosClient 接口。
func (m *MemoryNacosClient) CancelListenConfig(vo.ConfigParam) error {
	return nil
}
