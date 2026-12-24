// Package config 提供各应用的统一启动参数与配置加载。
package config

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/go-blade/pkg/logger"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/rest"
	"gopkg.in/yaml.v3"
)

// LoggingConfig 定义微服务运行日志的输出级别、格式与源码定位配置。
type LoggingConfig struct {
	// Level 最低输出日志级别（debug、info、warn、error，留空默认 info）。
	Level string `json:"level,optional" yaml:"level"`
	// Format 日志输出格式（json、text，留空默认 json）。
	Format string `json:"format,optional" yaml:"format"`
	// AddSource 是否为所有日志级别附加 caller 源码位置（false 时仍默认在 WARN/ERROR 附加）。
	AddSource bool `json:"addSource,optional" yaml:"addSource"`
}

// EffectiveLevel 返回规范化后的运行日志级别（留空回落为 info）。
func (c LoggingConfig) EffectiveLevel() string {
	lvl := strings.ToLower(strings.TrimSpace(c.Level))
	if lvl == "" {
		return "info"
	}
	return lvl
}

// EffectiveFormat 返回规范化后的运行日志格式（留空回落为 json）。
func (c LoggingConfig) EffectiveFormat() string {
	format := strings.ToLower(strings.TrimSpace(c.Format))
	if format == "" {
		return "json"
	}
	return format
}

// Validate 校验运行日志配置中的级别与格式是否合法。
func (c LoggingConfig) Validate() error {
	switch c.EffectiveLevel() {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("无效的 Logging.Level %q（仅允许 debug、info、warn、error）", c.Level)
	}
	switch c.EffectiveFormat() {
	case "json", "text":
	default:
		return fmt.Errorf("无效的 Logging.Format %q（仅允许 json、text）", c.Format)
	}
	return nil
}

// BaseServiceConfig 封装微服务通用的 go-zero REST 探针监听、Nacos 配置中心与运行日志声明。
// 业务服务可匿名嵌入该结构体，100% 保持现有 YAML 键路径与环境变量覆盖语义不变。
type BaseServiceConfig struct {
	rest.RestConf
	// Nacos 服务注册与动态配置中心连接参数。
	Nacos NacosConfig `json:"nacos,optional"`
	// Logging 统一运行日志配置（可选，支持 LOG_LEVEL / LOG_FORMAT 环境变量覆盖）。
	Logging LoggingConfig `json:"logging,optional"`
}

// GetNacos 返回 Nacos 配置中心与服务注册配置，统一满足 LoadService 的 nacosHolder 接口。
func (c BaseServiceConfig) GetNacos() NacosConfig {
	return c.Nacos
}

// GetLogging 返回统一运行日志配置，供 LoadService 执行自动校验与初始化读取。
func (c BaseServiceConfig) GetLogging() LoggingConfig {
	return c.Logging
}

// LoadService 按逻辑服务名加载环境共享引导和 Nacos 配置。
// 仅显式传入 -config-mode local 时允许读取完整本地配置，供离线开发与测试使用。
func LoadService(ctx context.Context, serviceName string, target any) error {
	file := flag.String("f", "../../deploy/nacos/bootstrap-dev.yaml", "引导配置文件路径")
	mode := flag.String("config-mode", "nacos", "配置来源：nacos 或 local")
	flag.Parse()
	return loadService(ctx, *file, *mode, serviceName, target)
}

var logicalServiceName = regexp.MustCompile(`^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$`)

// IsValidServiceName 校验逻辑服务名是否合法（小写字母数字连字符且不以 -api 结尾）。
func IsValidServiceName(serviceName string) bool {
	return logicalServiceName.MatchString(serviceName) && !strings.HasSuffix(serviceName, "-api")
}

// ServiceDataID 根据逻辑服务名推导服务专属 YAML 的 DataID。
func ServiceDataID(serviceName string) string { return serviceName + "-api.yaml" }

// LoadServiceFromFile 按逻辑服务名与指定模式加载配置（无 flag 解析，供 CLI 工具及测试调用）。
func LoadServiceFromFile(ctx context.Context, file, mode, serviceName string, target any, opts ...Option) error {
	return loadService(ctx, file, mode, serviceName, target, opts...)
}

func loadService(ctx context.Context, file, mode, serviceName string, target any, opts ...Option) error {
	if !IsValidServiceName(serviceName) {
		return fmt.Errorf("无效的逻辑服务名 %q", serviceName)
	}
	switch mode {
	case "local":
		if err := conf.Load(file, target); err != nil {
			return fmt.Errorf("无法读取本地配置 %q", file)
		}
		if holder, ok := target.(interface{ GetNacos() NacosConfig }); ok && len(holder.GetNacos().ServerConfigs) != 0 {
			return errors.New("本地模式不接受 Nacos 引导文件")
		}
		ApplyEnvOverrides(target)
	case "nacos":
		bootstrap, err := readServiceBootstrap(file, serviceName)
		if err != nil {
			return err
		}
		loader := NewLoader(opts...)
		defer loader.Close()
		if err := loader.LoadFromNacos(ctx, bootstrap, target); err != nil {
			return fmt.Errorf("加载服务 %s 的 Nacos 配置 (namespace=%s, group=%s): %w", serviceName, bootstrap.ClientConfig.NamespaceID, bootstrap.Group, err)
		}
		if upstreams, ok := target.(interface{ ConfigureNacosUpstreams() }); ok {
			upstreams.ConfigureNacosUpstreams()
		}
	default:
		return fmt.Errorf("未知的配置来源 %q", mode)
	}
	if holder, ok := target.(interface{ GetLogging() LoggingConfig }); ok {
		if err := holder.GetLogging().Validate(); err != nil {
			return err
		}
	}
	if validator, ok := target.(interface{ Validate() error }); ok {
		return validator.Validate()
	}
	return nil
}

func readServiceBootstrap(file, serviceName string) (NacosConfig, error) {
	bootstrap, err := readNacosBootstrap(file)
	if err != nil {
		return NacosConfig{}, err
	}
	name := strings.TrimSuffix(ServiceDataID(serviceName), ".yaml")
	nc := bootstrap.Nacos
	if bootstrap.Name != "" && bootstrap.Name != name {
		return NacosConfig{}, fmt.Errorf("引导文件 %q 与服务 %s 不匹配", file, serviceName)
	}
	if nc.DataID == "" {
		nc.DataID = ServiceProfileDataID(serviceName, nc.Profile)
	}
	if len(nc.SharedConfigs) == 0 {
		nc.SharedConfigs = []string{SharedServiceDataID, SharedProfileDataID(nc.Profile)}
		nc.optionalSharedConfigs = []string{SharedServiceDataID}
	}
	seen := map[string]bool{nc.DataID: true}
	for _, id := range nc.SharedConfigs {
		if !explicitDataID(id) || seen[id] {
			return NacosConfig{}, errors.New("Nacos 公共 DataID 必须是明确且不重复的 YAML 名称")
		}
		seen[id] = true
	}
	nc.strictServiceName = name
	return nc, nil
}

type nacosBootstrap struct {
	Profile string      `json:"profile,optional"`
	Name    string      `json:"name,optional"`
	Nacos   NacosConfig `json:"nacos"`
}

// ReadNacosBootstrap 读取环境连接参数，供发布工具使用。
func ReadNacosBootstrap(file string) (NacosConfig, error) {
	bootstrap, err := readNacosBootstrap(file)
	return bootstrap.Nacos, err
}

func readNacosBootstrap(file string) (nacosBootstrap, error) {
	raw, err := os.ReadFile(file)
	if err != nil {
		return nacosBootstrap{}, fmt.Errorf("读取引导文件 %q 失败: %w", file, err)
	}
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	var fields map[string]any
	if err := decoder.Decode(&fields); err != nil {
		return nacosBootstrap{}, fmt.Errorf("引导文件 %q 不是有效的 YAML", file)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nacosBootstrap{}, errors.New("引导文件只能包含一个 YAML 文档")
	}
	if err := checkBootstrapKeys(fields, "Profile", "Nacos", "Name"); err != nil {
		return nacosBootstrap{}, fmt.Errorf("引导文件 %q: %w", file, err)
	}
	nacosKey, _ := findCaseInsensitiveKey(fields, "Nacos")
	nacosFields, _ := toStringAnyMap(fields[nacosKey])
	allowed := []string{"Profile", "ServerConfigs", "ClientConfig", "Group"}
	if _, legacy := findCaseInsensitiveKey(fields, "Name"); legacy {
		allowed = append(allowed, "DataID", "SharedConfigs")
	}
	if err := checkBootstrapKeys(nacosFields, allowed...); err != nil {
		return nacosBootstrap{}, fmt.Errorf("引导文件 %q 的 Nacos 配置: %w", file, err)
	}
	clientKey, _ := findCaseInsensitiveKey(nacosFields, "ClientConfig")
	clientFields, _ := toStringAnyMap(nacosFields[clientKey])
	if err := checkBootstrapKeys(clientFields, "NamespaceID", "TimeoutMs", "Username", "Password", "LogDir", "CacheDir", "LogLevel"); err != nil {
		return nacosBootstrap{}, fmt.Errorf("引导文件 %q 的 Nacos.ClientConfig: %w", file, err)
	}
	serverKey, _ := findCaseInsensitiveKey(nacosFields, "ServerConfigs")
	servers, _ := nacosFields[serverKey].([]any)
	for i, entry := range servers {
		serverFields, _ := toStringAnyMap(entry)
		if err := checkBootstrapKeys(serverFields, "IPAddr", "Port", "Scheme", "ContextPath"); err != nil {
			return nacosBootstrap{}, fmt.Errorf("引导文件 %q 的 Nacos.ServerConfigs[%d]: %w", file, i, err)
		}
	}
	var bootstrap nacosBootstrap
	if err := conf.LoadConfigFromYamlBytes(raw, &bootstrap); err != nil {
		return nacosBootstrap{}, fmt.Errorf("无法解析引导文件 %q 的 Nacos 配置", file)
	}
	if _, legacy := findCaseInsensitiveKey(fields, "Name"); legacy && strings.TrimSpace(bootstrap.Name) == "" {
		return nacosBootstrap{}, fmt.Errorf("引导文件 %q 声明的 Name 不能为空", file)
	}
	nc := &bootstrap.Nacos
	if len(nc.ServerConfigs) == 0 {
		return nacosBootstrap{}, fmt.Errorf("引导文件 %q 必须配置 Nacos.ServerConfigs", file)
	}
	for i, server := range nc.ServerConfigs {
		if strings.TrimSpace(server.IPAddr) == "" || server.Port == 0 || server.Port > 65535 ||
			(server.Scheme != "" && server.Scheme != "http" && server.Scheme != "https") {
			return nacosBootstrap{}, fmt.Errorf("引导文件 %q 的 Nacos.ServerConfigs[%d] 地址、端口或协议无效", file, i)
		}
	}
	if nc.DataID != "" && !explicitDataID(nc.DataID) {
		return nacosBootstrap{}, fmt.Errorf("引导文件 %q 的 Nacos.DataID 必须是明确的 YAML 名称", file)
	}
	topProfileRaw := strings.TrimSpace(bootstrap.Profile)
	nacosProfileRaw := strings.TrimSpace(nc.Profile)
	profile := DefaultProfile
	if topProfileRaw != "" {
		parsedTop, parseErr := ParseProfile(topProfileRaw)
		if parseErr != nil {
			return nacosBootstrap{}, fmt.Errorf("引导文件 %q: %w", file, parseErr)
		}
		profile = parsedTop
	}
	if nacosProfileRaw != "" {
		parsedNacos, parseErr := ParseProfile(nacosProfileRaw)
		if parseErr != nil {
			return nacosBootstrap{}, fmt.Errorf("引导文件 %q 的 Nacos.Profile: %w", file, parseErr)
		}
		if topProfileRaw != "" && parsedNacos != profile {
			return nacosBootstrap{}, fmt.Errorf("引导文件 %q 的顶层 Profile (%s) 与 Nacos.Profile (%s) 不一致", file, profile, parsedNacos)
		}
		profile = parsedNacos
	}
	if rawEnv, ok := os.LookupEnv(EnvAppEnv); ok && strings.TrimSpace(rawEnv) != "" {
		parsedEnv, parseErr := ParseProfile(rawEnv)
		if parseErr != nil {
			return nacosBootstrap{}, fmt.Errorf("环境变量 %s 无效: %w", EnvAppEnv, parseErr)
		}
		profile = parsedEnv
	}
	nc.Profile = profile
	if nc.ClientConfig.NamespaceID = strings.TrimSpace(nc.ClientConfig.NamespaceID); nc.ClientConfig.NamespaceID == "" {
		nc.ClientConfig.NamespaceID = nc.Profile
	}
	if nc.Group = strings.TrimSpace(nc.Group); nc.Group == "" {
		nc.Group = DefaultGroup
	}
	if value, ok := os.LookupEnv(EnvNacosUsername); ok {
		nc.ClientConfig.Username = value
	}
	if value, ok := os.LookupEnv(EnvNacosPassword); ok {
		nc.ClientConfig.Password = value
	}
	return bootstrap, nil
}

func checkBootstrapKeys(fields map[string]any, allowed ...string) error {
	for key := range fields {
		i := slices.IndexFunc(allowed, func(name string) bool { return strings.EqualFold(key, name) })
		if i < 0 {
			return fmt.Errorf("未知或重复的字段 %q", key)
		}
		allowed[i] = ""
	}
	return nil
}

func explicitDataID(id string) bool {
	return id == strings.TrimSpace(id) && (strings.HasSuffix(id, ".yaml") && len(id) > 5 || strings.HasSuffix(id, ".yml") && len(id) > 4)
}

// applySecretEnvForTarget 将部署环境变量中的密钥注入合成配置 Map。
// 仅当 target 结构体确实声明对应字段路径（含匿名内嵌）且环境变量值非空（非纯空白）时才自动建节并写入，
// 避免向不含该字段的服务配置（如 gateway 的 DB、ai 的 Email）写入未知 YAML 字段或用空串覆盖既有值。
func applySecretEnvForTarget(merged map[string]any, target any) {
	paths := map[string]string{
		EnvDatabaseDSN: "DB.DSN", EnvRedisPass: "Redis.Pass",
		EnvJWTAccessSecret: "Auth.AccessSecret", "AUTH_CLIENT_SECRET_KEY": "Auth.ClientSecretKey",
		EnvHydraAdminURL:    "Auth.HydraAdminURL",
		"BLADE_CSRF_SECRET": "BrowserSession.CSRFSecret",
		"EMAIL_HMAC_SECRET": "Email.HMACSecret", "SMTP_USERNAME": "Email.Username", "SMTP_PASSWORD": "Email.Password",
		"REPORT_USERNAME": "Report.Username", "REPORT_PASSWORD": "Report.Password",
	}
	setSecretField := func(path, secret string) {
		if !hasStructFieldPath(target, path) {
			return
		}
		section, field, ok := strings.Cut(path, ".")
		if !ok {
			return
		}
		sectionKey, exists := findCaseInsensitiveKey(merged, section)
		if !exists {
			sectionKey = section
		}
		var group map[string]any
		if exists && merged[sectionKey] != nil {
			var isMap bool
			group, isMap = toStringAnyMap(merged[sectionKey])
			if !isMap {
				return
			}
		} else {
			group = make(map[string]any)
			merged[sectionKey] = group
		}
		if fieldKey, found := findCaseInsensitiveKey(group, field); found {
			field = fieldKey
		}
		group[field] = secret
	}
	for name, path := range paths {
		secret, supplied := os.LookupEnv(name)
		if !supplied || strings.TrimSpace(secret) == "" {
			continue
		}
		setSecretField(path, secret)
	}
	if canonicalSecret, canonicalSupplied := os.LookupEnv(EnvHydraAdminURL); !canonicalSupplied || strings.TrimSpace(canonicalSecret) == "" {
		if legacySecret, legacySupplied := os.LookupEnv(EnvLegacyHydraAdminURL); legacySupplied && strings.TrimSpace(legacySecret) != "" && hasStructFieldPath(target, "Auth.HydraAdminURL") {
			logger.Component("config").Warn(context.Background(), "deprecated environment variable used",
				logger.Event("config.env.deprecated"),
				logger.String("deprecated_env", EnvLegacyHydraAdminURL),
				logger.String("replacement_env", EnvHydraAdminURL),
			)
			setSecretField("Auth.HydraAdminURL", legacySecret)
		}
	}
}
