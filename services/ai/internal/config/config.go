// Package config 定义 AI 提示词管理与渲染微服务的配置模型。
package config

import (
	pkgconfig "github.com/go-blade/pkg/config"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
)

// PromptConfig 定义提示词模板长度与变量上限配置。
type PromptConfig struct {
	// MaxFixedLength 固定指令最大字符数（默认 32768）
	MaxFixedLength int `json:"maxFixedLength,optional"`
	// MaxUserTemplateLength 用户输入模板最大字符数（默认 32768）
	MaxUserTemplateLength int `json:"maxUserTemplateLength,optional"`
	// MaxVariableCount 单个提示词允许声明的最大变量数量（默认 100）
	MaxVariableCount int `json:"maxVariableCount,optional"`
	// MaxRenderedLength 渲染输出消息总字符数上限（默认 131072）
	MaxRenderedLength int `json:"maxRenderedLength,optional"`
}

// UpstreamConfig 定义 AI 服务依赖的系统权限服务 RPC 连接。
type UpstreamConfig struct {
	// System 系统身份、权限与数据范围服务。
	System pkgrpc.ClientConfig `json:"system,optional"`
}

// Config 包含 AI 微服务运行所需的全部配置。
type Config struct {
	pkgconfig.BaseServiceConfig
	serviceboot.RPCServiceConfig
	Upstreams UpstreamConfig `json:"upstreams,optional"`
	Prompt    PromptConfig   `json:"prompt,optional"`
}

// ConfigureNacosUpstreams 使用逻辑服务名配置 System 访问。
func (c *Config) ConfigureNacosUpstreams() {
	c.Upstreams.System = c.Upstreams.System.ForService("system")
}
