// Package config 提供微服务统一配置加载与配置中心能力。
// 支持本地 YAML 配置文件与 Nacos 远程动态配置中心（含多公共配置集深度合并）的无缝适配。
package config

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/nacos-group/nacos-sdk-go/v2/clients"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/config_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
	"github.com/zeromicro/go-zero/core/conf"
	"gopkg.in/yaml.v3"
)

// DefaultGroup 是 Nacos 默认配置分组。
const DefaultGroup = "DEFAULT_GROUP"

// DefaultNamespace 是 Nacos 公共命名空间的 ID。
const DefaultNamespace = "public"

// ProfileDev 表示本地与开发隔离环境等级。
const ProfileDev = "dev"

// ProfileTest 表示测试与预发验证环境等级。
const ProfileTest = "test"

// ProfileProd 表示生产及默认 Fail-Closed 严格环境等级。
const ProfileProd = "prod"

// DefaultProfile 是未显式声明环境等级时的 Fail-Closed 默认值。
const DefaultProfile = ProfileProd

// SharedServiceDataID 是同环境各服务共同读取的可选基础公共配置集。
const SharedServiceDataID = "blade-common.yaml"

// ParseProfile 校验并规范化环境等级字符串（仅允许 dev、test、prod）；空字符串按 Fail-Closed 规则回落为 prod。
func ParseProfile(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return DefaultProfile, nil
	case ProfileDev:
		return ProfileDev, nil
	case ProfileTest:
		return ProfileTest, nil
	case ProfileProd:
		return ProfileProd, nil
	default:
		return "", fmt.Errorf("无效的环境等级 Profile %q（仅允许 dev、test、prod）", raw)
	}
}

// SharedProfileDataID 返回指定环境等级的必选环境公共配置集 DataID（blade-common-{profile}.yaml）。
func SharedProfileDataID(profile string) string {
	p, err := ParseProfile(profile)
	if err != nil {
		p = DefaultProfile
	}
	return "blade-common-" + p + ".yaml"
}

// ServiceProfileDataID 返回指定逻辑服务名与环境等级的服务专属配置集 DataID（{service}-api-{profile}.yaml）。
func ServiceProfileDataID(serviceName, profile string) string {
	p, err := ParseProfile(profile)
	if err != nil {
		p = DefaultProfile
	}
	return serviceName + "-api-" + p + ".yaml"
}

// 环境变量名称常量，用于零配置/环境变量启动时自动探测 Nacos。
const (
	// EnvNacosAddr Nacos 主机或完整地址 (例如 "127.0.0.1:8848" 或 "127.0.0.1")
	EnvNacosAddr = "NACOS_ADDR"
	// EnvNacosHost Nacos 主机 IP 或域名 (例如 "127.0.0.1")
	EnvNacosHost = "NACOS_HOST"
	// EnvNacosPort Nacos 端口号 (例如 "8848")
	EnvNacosPort = "NACOS_PORT"
	// EnvNacosNamespace Nacos 命名空间 ID (如 "public", "dev", "dev-go", "test", "prod")
	EnvNacosNamespace = "NACOS_NAMESPACE"
	// EnvNacosGroup Nacos 配置分组 (默认为 DEFAULT_GROUP)
	EnvNacosGroup = "NACOS_GROUP"
	// EnvNacosDataID Nacos 配置集 ID (如 "auth-api.yaml")
	EnvNacosDataID = "NACOS_DATA_ID"
	// EnvNacosSharedDataIDs Nacos 公共共享配置集 ID 列表，多个以英文逗号分隔 (如 "blade-common.yaml")
	EnvNacosSharedDataIDs = "NACOS_SHARED_DATA_IDS"
	// EnvNacosUsername Nacos 认证用户名
	EnvNacosUsername = "NACOS_USERNAME"
	// EnvNacosPassword Nacos 认证密码
	EnvNacosPassword = "NACOS_PASSWORD"
	// EnvAppEnv 当前微服务运行环境模式 (如 "dev", "test", "prod")
	EnvAppEnv = "APP_ENV"
	// EnvServiceHost 微服务 HTTP 监听地址覆盖环境变量
	EnvServiceHost = "SERVICE_HOST"
	// EnvServicePort 微服务 HTTP 监听端口覆盖环境变量
	EnvServicePort = "SERVICE_PORT"
	// EnvRPCListenOn 微服务 gRPC 监听地址覆盖环境变量
	EnvRPCListenOn = "RPC_LISTEN_ON"
	// EnvDatabaseDSN 数据库完整 DSN 的部署 Secret 环境变量。
	EnvDatabaseDSN = "BLADE_DB_DSN"
	// EnvRedisHost Redis 连接地址覆盖环境变量 (如 "blade-redis:6379")
	EnvRedisHost = "REDIS_HOST"
	// EnvRedisPass Redis 认证密码覆盖环境变量
	EnvRedisPass = "REDIS_PASS"
	// EnvRedisType Redis 部署模式覆盖环境变量 ("node" 或 "cluster")
	EnvRedisType = "REDIS_TYPE"
	// EnvRedisEnabled Redis 启用开关覆盖环境变量。
	EnvRedisEnabled = "REDIS_ENABLED"
	// EnvMQEnabled 消息队列启用开关覆盖环境变量。
	EnvMQEnabled = "MQ_ENABLED"
	// EnvMQDriver 消息队列驱动覆盖环境变量 ("auto", "memory", "redis", "kafka")
	EnvMQDriver = "MQ_DRIVER"
	// EnvKafkaBrokers Kafka Broker 列表覆盖环境变量（逗号分隔）
	EnvKafkaBrokers = "KAFKA_BROKERS"
	// EnvJWTAccessSecret JWT 对称签名密钥覆盖环境变量
	EnvJWTAccessSecret = "JWT_ACCESS_SECRET"
	// EnvJWKSURL OIDC JWKS 公钥集合 URL 覆盖环境变量
	EnvJWKSURL = "AUTH_JWKS_URL"
	// EnvOTLPEndpoint OpenTelemetry 标准上报端点覆盖环境变量
	EnvOTLPEndpoint = "OTEL_EXPORTER_OTLP_ENDPOINT"
	// EnvUpstreamAuthTarget 网关下游 Auth gRPC 目标地址覆盖环境变量
	EnvUpstreamAuthTarget = "UPSTREAM_AUTH_TARGET"
	// EnvUpstreamSystemTarget 网关下游 System gRPC 目标地址覆盖环境变量
	EnvUpstreamSystemTarget = "UPSTREAM_SYSTEM_TARGET"
	// EnvUpstreamDeskTarget 网关下游 Desk gRPC 目标地址覆盖环境变量
	EnvUpstreamDeskTarget = "UPSTREAM_DESK_TARGET"
	// EnvUpstreamResourceTarget 网关下游 Resource gRPC 目标地址覆盖环境变量
	EnvUpstreamResourceTarget = "UPSTREAM_RESOURCE_TARGET"
	// EnvUpstreamAITarget 网关下游 AI gRPC 目标地址覆盖环境变量
	EnvUpstreamAITarget = "UPSTREAM_AI_TARGET"
)

// NacosClient 是配置中心客户端接口，便于单元测试与 Mock。
type NacosClient interface {
	GetConfig(param vo.ConfigParam) (string, error)
	ListenConfig(param vo.ConfigParam) error
	CancelListenConfig(param vo.ConfigParam) error
}

// NacosConfig 包含连接 Nacos 配置中心所需的基础参数。
type NacosConfig struct {
	// Profile 运行环境等级 (dev、test、prod)，作为配置分层后缀与安全严格度的唯一事实来源
	Profile string `json:"profile,optional" yaml:"profile"`
	// ServerConfigs Nacos 服务端节点配置
	ServerConfigs []ServerConfig `json:"serverConfigs,optional" yaml:"serverConfigs"`
	// ClientConfig Nacos 客户端通用配置
	ClientConfig ClientConfig `json:"clientConfig,optional" yaml:"clientConfig"`
	// DataID 微服务专属配置集 ID (如 auth-api-dev.yaml)
	DataID string `json:"dataId,optional" yaml:"dataId"`
	// Group 配置分组 (默认为 DEFAULT_GROUP)
	Group string `json:"group,optional" yaml:"group"`
	// SharedConfigs 公共共享配置集 DataID 列表 (如 ["blade-common.yaml", "blade-common-dev.yaml"])，按声明顺序深度合并并由专属 DataID 覆盖
	SharedConfigs         []string `json:"sharedConfigs,optional" yaml:"sharedConfigs"`
	optionalSharedConfigs []string
	strictServiceName     string
	rpcSecurityGroup      string
}

// EffectiveProfile 返回解析规范化后的运行环境等级；未配置或非法值按 Fail-Closed 规则回落为 prod。
func (nc NacosConfig) EffectiveProfile() string {
	p, err := ParseProfile(nc.Profile)
	if err != nil {
		return ProfileProd
	}
	return p
}

// IsDevProfile 报告当前 Nacos 配置是否显式运行在 dev 环境等级。
func (nc NacosConfig) IsDevProfile() bool {
	return nc.EffectiveProfile() == ProfileDev
}

func (nc NacosConfig) isOptionalSharedConfig(id string) bool {
	for _, opt := range nc.optionalSharedConfigs {
		if normalizeDataID(opt) == id {
			return true
		}
	}
	return false
}

func isConfigNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not found") || strings.Contains(msg, "not exist")
}

// ServerConfig 定义 Nacos 单个节点连接地址。
type ServerConfig struct {
	// IPAddr 节点 IP 或域名
	IPAddr string `json:"ipAddr" yaml:"ipAddr"`
	// Port 节点端口号
	Port uint64 `json:"port" yaml:"port"`
	// Scheme 协议 (http 或 https，默认为 http)
	Scheme string `json:"scheme,optional" yaml:"scheme"`
	// ContextPath 请求上下文路径 (默认为 /nacos)
	ContextPath string `json:"contextPath,optional" yaml:"contextPath"`
}

// ClientConfig 定义 Nacos 客户端的命名空间、凭证与本地缓存设置。
type ClientConfig struct {
	// NamespaceID 命名空间 ID (如 dev, dev-go, test, prod 或具体 UUID)
	NamespaceID string `json:"namespaceId,optional" yaml:"namespaceId"`
	// TimeoutMs 请求超时时间 (毫秒，默认为 5000)
	TimeoutMs uint64 `json:"timeoutMs,optional" yaml:"timeoutMs"`
	// Username 鉴权用户名
	Username string `json:"username,optional" yaml:"username"`
	// Password 鉴权密码
	Password string `json:"password,optional" yaml:"password"`
	// LogDir 日志输出目录
	LogDir string `json:"logDir,optional" yaml:"logDir"`
	// CacheDir 本地快照缓存目录
	CacheDir string `json:"cacheDir,optional" yaml:"cacheDir"`
	// LogLevel 日志级别 (debug, info, warn, error，默认为 warn)
	LogLevel string `json:"logLevel,optional" yaml:"logLevel"`
}

// Loader 是配置加载器，支持本地与远程配置拉取、多配置深度合并与监听。
type Loader struct {
	client NacosClient
	owned  bool
	closed bool
	mu     sync.RWMutex
}

// Option 定义 Loader 初始化函数选项。
type Option func(*Loader)

// WithClient 注入自定义 NacosClient (主要用于单元测试与 Mock)。
func WithClient(client NacosClient) Option {
	return func(l *Loader) {
		l.client = client
	}
}

// NewLoader 创建一个新的配置加载器。
func NewLoader(opts ...Option) *Loader {
	l := &Loader{}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// Close 停止使用加载器并关闭它创建的客户端，不关闭调用方注入的客户端。
func (l *Loader) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	if l.owned {
		if client, ok := l.client.(interface{ CloseClient() }); ok {
			client.CloseClient()
		}
		l.client = nil
		l.owned = false
	}
}

type isolatedNacosClient struct {
	config_client.IConfigClient
	cacheDir string
}

func (c *isolatedNacosClient) CloseClient() {
	c.IConfigClient.CloseClient()
	_ = os.RemoveAll(c.cacheDir)
}

// CreateNacosClient 根据 NacosConfig 构建标准的 nacos-sdk-go/v2 配置客户端。
func CreateNacosClient(nc NacosConfig) (config_client.IConfigClient, error) {
	var scs []constant.ServerConfig
	for _, sc := range nc.ServerConfigs {
		scheme := sc.Scheme
		if scheme == "" {
			scheme = "http"
		}
		contextPath := sc.ContextPath
		if contextPath == "" {
			contextPath = "/nacos"
		}
		scs = append(scs, constant.ServerConfig{
			IpAddr:      sc.IPAddr,
			Port:        sc.Port,
			Scheme:      scheme,
			ContextPath: contextPath,
		})
	}

	timeout := nc.ClientConfig.TimeoutMs
	if timeout == 0 {
		timeout = 5000
	}
	logLevel := nc.ClientConfig.LogLevel
	if logLevel == "" {
		logLevel = "warn"
	}
	logDir := nc.ClientConfig.LogDir
	if logDir == "" {
		logDir = filepath.Join(os.TempDir(), "nacos", "log")
	}
	cacheDir := nc.ClientConfig.CacheDir
	if cacheDir == "" {
		cacheDir = filepath.Join(os.TempDir(), "nacos", "cache")
	}
	strict := nc.strictServiceName != ""
	if strict {
		var err error
		cacheDir, err = os.MkdirTemp("", "blade-nacos-")
		if err != nil {
			return nil, err
		}
	}

	cc := constant.ClientConfig{
		NamespaceId:         nc.ClientConfig.NamespaceID,
		TimeoutMs:           timeout,
		NotLoadCacheAtStart: true,
		DisableUseSnapShot:  strict,
		LogDir:              logDir,
		CacheDir:            cacheDir,
		LogLevel:            logLevel,
		Username:            nc.ClientConfig.Username,
		Password:            nc.ClientConfig.Password,
	}

	client, err := clients.NewConfigClient(
		vo.NacosClientParam{
			ClientConfig:  &cc,
			ServerConfigs: scs,
		},
	)
	if !strict {
		return client, err
	}
	if err != nil {
		_ = os.RemoveAll(cacheDir)
		return nil, err
	}
	return &isolatedNacosClient{IConfigClient: client, cacheDir: cacheDir}, nil
}

// parseSharedDataIDs 解析并清理共享配置 DataID 列表，自动补全 .yaml 后缀并去重。
func parseSharedDataIDs(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	seen := make(map[string]struct{}, len(parts))
	var res []string
	for _, p := range parts {
		id := normalizeDataID(p)
		if id == "" {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		res = append(res, id)
	}
	return res
}

// normalizeDataID 规范化单个 DataID 字符串，若无 .yaml/.yml 后缀则自动追加 .yaml。
func normalizeDataID(raw string) string {
	id := strings.TrimSpace(raw)
	if id == "" {
		return ""
	}
	if !strings.HasSuffix(id, ".yaml") && !strings.HasSuffix(id, ".yml") {
		id += ".yaml"
	}
	return id
}

// DetectNacosConfigFromEnv 尝试从系统环境变量中探测 Nacos 配置。
// 支持 NACOS_ADDR / NACOS_HOST / NACOS_PORT / NACOS_NAMESPACE / NACOS_GROUP / NACOS_DATA_ID / NACOS_SHARED_DATA_IDS 等。
// 若未提供 DataID，可通过 fallbackServiceName 或 target 结构体中提取的服务名推导为 "${serviceName}.yaml"。
func DetectNacosConfigFromEnv(fallbackServiceName string) (NacosConfig, bool) {
	addr := strings.TrimSpace(os.Getenv(EnvNacosAddr))
	host := strings.TrimSpace(os.Getenv(EnvNacosHost))
	portStr := strings.TrimSpace(os.Getenv(EnvNacosPort))

	if addr == "" && host == "" {
		return NacosConfig{}, false
	}

	var ip string
	var port uint64 = 8848

	if addr != "" {
		if strings.Contains(addr, ":") {
			parts := strings.Split(addr, ":")
			ip = parts[0]
			if p, err := strconv.ParseUint(parts[1], 10, 64); err == nil && p > 0 {
				port = p
			}
		} else {
			ip = addr
		}
	} else {
		ip = host
	}

	if portStr != "" {
		if p, err := strconv.ParseUint(portStr, 10, 64); err == nil && p > 0 {
			port = p
		}
	}

	profile := ""
	if rawEnv := strings.TrimSpace(os.Getenv(EnvAppEnv)); rawEnv != "" {
		if parsed, err := ParseProfile(rawEnv); err == nil {
			profile = parsed
		}
	}
	ns := strings.TrimSpace(os.Getenv(EnvNacosNamespace))
	if ns == "" {
		ns = strings.TrimSpace(os.Getenv(EnvAppEnv))
	}

	group := strings.TrimSpace(os.Getenv(EnvNacosGroup))
	if group == "" {
		group = DefaultGroup
	}

	dataID := strings.TrimSpace(os.Getenv(EnvNacosDataID))
	if dataID == "" && fallbackServiceName != "" {
		dataID = normalizeDataID(fallbackServiceName)
	} else if dataID != "" {
		dataID = normalizeDataID(dataID)
	}

	sharedConfigs := parseSharedDataIDs(os.Getenv(EnvNacosSharedDataIDs))

	nc := NacosConfig{
		Profile: profile,
		ServerConfigs: []ServerConfig{
			{
				IPAddr: ip,
				Port:   port,
			},
		},
		ClientConfig: ClientConfig{
			NamespaceID: ns,
			Username:    strings.TrimSpace(os.Getenv(EnvNacosUsername)),
			Password:    strings.TrimSpace(os.Getenv(EnvNacosPassword)),
		},
		DataID:        dataID,
		Group:         group,
		SharedConfigs: sharedConfigs,
	}

	return nc, true
}

// inferServiceNameFromTarget 尝试反射获取 target 中 Name 字段的值，便于自动推导 DataID。
func inferServiceNameFromTarget(target any) string {
	if target == nil {
		return ""
	}
	val := reflect.ValueOf(target)
	if val.Kind() == reflect.Ptr {
		val = val.Elem()
	}
	if val.Kind() != reflect.Struct {
		return ""
	}
	nameField := val.FieldByName("Name")
	if nameField.IsValid() && nameField.Kind() == reflect.String {
		return nameField.String()
	}
	return ""
}

// backfillNacosConfig 在远程配置加载完成后，若远程 YAML 未显式声明 Nacos 连接参数，
// 自动将引导阶段的 NacosConfig 回填至 target 结构体的 Nacos 字段中，确保后续服务注册与 nacos:/// 服务发现正常工作。
func backfillNacosConfig(target any, bootstrap NacosConfig) {
	if target == nil || len(bootstrap.ServerConfigs) == 0 {
		return
	}
	val := reflect.ValueOf(target)
	if val.Kind() != reflect.Ptr || val.IsNil() {
		return
	}
	elem := val.Elem()
	if elem.Kind() != reflect.Struct {
		return
	}
	nacosField := elem.FieldByName("Nacos")
	if !nacosField.IsValid() || !nacosField.CanSet() || nacosField.Type() != reflect.TypeOf(NacosConfig{}) {
		return
	}
	if bootstrap.strictServiceName != "" {
		nacosField.Set(reflect.ValueOf(bootstrap))
		return
	}
	current, ok := nacosField.Interface().(NacosConfig)
	if !ok {
		return
	}
	if len(current.ServerConfigs) == 0 {
		current.ServerConfigs = bootstrap.ServerConfigs
	}
	if current.ClientConfig.NamespaceID == "" {
		current.ClientConfig.NamespaceID = bootstrap.ClientConfig.NamespaceID
	}
	if current.ClientConfig.Username == "" {
		current.ClientConfig.Username = bootstrap.ClientConfig.Username
	}
	if current.ClientConfig.Password == "" {
		current.ClientConfig.Password = bootstrap.ClientConfig.Password
	}
	if current.ClientConfig.TimeoutMs == 0 {
		current.ClientConfig.TimeoutMs = bootstrap.ClientConfig.TimeoutMs
	}
	if current.ClientConfig.LogDir == "" {
		current.ClientConfig.LogDir = bootstrap.ClientConfig.LogDir
	}
	if current.ClientConfig.CacheDir == "" {
		current.ClientConfig.CacheDir = bootstrap.ClientConfig.CacheDir
	}
	if current.ClientConfig.LogLevel == "" {
		current.ClientConfig.LogLevel = bootstrap.ClientConfig.LogLevel
	}
	if current.Group == "" {
		if bootstrap.Group != "" {
			current.Group = bootstrap.Group
		} else {
			current.Group = DefaultGroup
		}
	}
	if current.DataID == "" {
		current.DataID = bootstrap.DataID
	}
	if current.Profile == "" {
		current.Profile = bootstrap.Profile
	}
	if len(current.SharedConfigs) == 0 && len(bootstrap.SharedConfigs) > 0 {
		current.SharedConfigs = append([]string(nil), bootstrap.SharedConfigs...)
	}
	if len(current.optionalSharedConfigs) == 0 && len(bootstrap.optionalSharedConfigs) > 0 {
		current.optionalSharedConfigs = append([]string(nil), bootstrap.optionalSharedConfigs...)
	}
	nacosField.Set(reflect.ValueOf(current))
}

// ApplyEnvOverrides 基于云原生标准环境变量对已加载的目标配置结构体指针执行覆盖。
// 仅当对应的系统环境变量存在且非空时才覆盖对应字段（通过大小写无关的路径反射设置），
// 对不包含某子结构体的服务配置（如网关没有 DB 字段）自动安全跳过，实现零侵入向后兼容。
func ApplyEnvOverrides(target any) {
	if target == nil {
		return
	}
	val := reflect.ValueOf(target)
	if val.Kind() != reflect.Ptr || val.IsNil() {
		return
	}
	root := val.Elem()
	if root.Kind() != reflect.Struct {
		return
	}

	if v := strings.TrimSpace(os.Getenv(EnvServiceHost)); v != "" {
		setStringByPath(root, "Host", v)
	}
	if v := strings.TrimSpace(os.Getenv(EnvServicePort)); v != "" {
		if port, err := strconv.Atoi(v); err == nil && port > 0 {
			setIntByPath(root, "Port", int64(port))
		}
	}
	if v := strings.TrimSpace(os.Getenv(EnvRPCListenOn)); v != "" {
		setStringByPath(root, "RpcServer.ListenOn", v)
	}

	if v := strings.TrimSpace(os.Getenv(EnvDatabaseDSN)); v != "" {
		setStringByPath(root, "DB.DSN", v)
	}

	// Redis 环境变量覆盖
	setBoolEnvByPath(root, "Redis.Enabled", EnvRedisEnabled)
	if v := strings.TrimSpace(os.Getenv(EnvRedisHost)); v != "" {
		if !strings.Contains(v, ":") {
			v += ":6379"
		}
		setStringByPath(root, "Redis.Host", v)
	}
	if v, ok := os.LookupEnv(EnvRedisPass); ok && strings.TrimSpace(v) != "" {
		setStringByPath(root, "Redis.Pass", strings.TrimSpace(v))
	}
	if v := strings.TrimSpace(os.Getenv(EnvRedisType)); v != "" {
		setStringByPath(root, "Redis.Type", v)
	}

	// MQ / Kafka 环境变量覆盖
	setBoolEnvByPath(root, "MQ.Enabled", EnvMQEnabled)
	if v := strings.TrimSpace(os.Getenv(EnvMQDriver)); v != "" {
		setStringByPath(root, "MQ.Driver", v)
	}
	if v := strings.TrimSpace(os.Getenv(EnvKafkaBrokers)); v != "" {
		var brokers []string
		for _, part := range strings.Split(v, ",") {
			if b := strings.TrimSpace(part); b != "" {
				brokers = append(brokers, b)
			}
		}
		if len(brokers) > 0 {
			setStringSliceByPath(root, "MQ.Kafka.Brokers", brokers)
		}
	}

	// JWT / OIDC 环境变量覆盖
	if v := strings.TrimSpace(os.Getenv(EnvJWTAccessSecret)); v != "" {
		setStringByPath(root, "Auth.AccessSecret", v)
	}
	if v := strings.TrimSpace(os.Getenv(EnvJWKSURL)); v != "" {
		setStringByPath(root, "Auth.JWKSURL", v)
	}

	// OpenTelemetry Telemetry 端点覆盖（兼容 go-zero RestConf 内嵌的 Telemetry.Endpoint）
	if v := strings.TrimSpace(os.Getenv(EnvOTLPEndpoint)); v != "" {
		setStringByPath(root, "Telemetry.Endpoint", v)
		if !strings.Contains(v, "/api/traces") {
			setStringByPath(root, "Telemetry.Batcher", "otlphttp")
		}
	}

	// 网关下游 gRPC Upstreams 目标地址覆盖
	// 可选认证与报表集成仅在部署显式配置时启用，凭据不进入前端配置。
	for envName, path := range map[string]string{"HYDRA_ADMIN_URL": "Auth.HydraAdminURL", "AUTH_CLIENT_SECRET_KEY": "Auth.ClientSecretKey", "EMAIL_HMAC_SECRET": "Email.HMACSecret", "SMTP_HOST": "Email.Host", "SMTP_USERNAME": "Email.Username", "SMTP_PASSWORD": "Email.Password", "SMTP_FROM": "Email.From", "REPORT_URL": "Report.URL", "REPORT_USERNAME": "Report.Username", "REPORT_PASSWORD": "Report.Password"} {
		if value, ok := os.LookupEnv(envName); ok {
			setStringByPath(root, path, value)
		}
	}
	setBoolEnvByPath(root, "Email.Enabled", "EMAIL_LOGIN_ENABLED")
	setBoolEnvByPath(root, "Auth.PasswordEmailRequired", "AUTH_PASSWORD_EMAIL_REQUIRED")
	setBoolEnvByPath(root, "Report.Enabled", "REPORT_ENABLED")
	if value, err := strconv.Atoi(os.Getenv("SMTP_PORT")); err == nil && value > 0 {
		setIntByPath(root, "Email.Port", int64(value))
	}
	for envName, path := range map[string]string{"AUTH_CLIENT_SCOPES": "Auth.ClientScopes", "AUTH_CLIENT_REDIRECT_URIS": "Auth.ClientRedirectURIs", "GATEWAY_TRUSTED_PROXY_CIDRS": "TrustedProxyCIDRs"} {
		if raw, ok := os.LookupEnv(envName); ok {
			values := []string{}
			for _, value := range strings.Split(raw, ",") {
				if value = strings.TrimSpace(value); value != "" {
					values = append(values, value)
				}
			}
			setStringSliceByPath(root, path, values)
		}
	}
	if v := strings.TrimSpace(os.Getenv(EnvUpstreamAuthTarget)); v != "" {
		setStringByPath(root, "Upstreams.Auth.Target", v)
	}
	if v := strings.TrimSpace(os.Getenv(EnvUpstreamSystemTarget)); v != "" {
		setStringByPath(root, "Upstreams.System.Target", v)
	}
	if v := strings.TrimSpace(os.Getenv(EnvUpstreamDeskTarget)); v != "" {
		setStringByPath(root, "Upstreams.Desk.Target", v)
	}
	if v := strings.TrimSpace(os.Getenv(EnvUpstreamResourceTarget)); v != "" {
		setStringByPath(root, "Upstreams.Resource.Target", v)
	}
	if v := strings.TrimSpace(os.Getenv(EnvUpstreamAITarget)); v != "" {
		setStringByPath(root, "Upstreams.AI.Target", v)
	}
}

func findStructFieldCaseInsensitive(structVal reflect.Value, name string) (reflect.Value, bool) {
	if structVal.Kind() == reflect.Ptr {
		if structVal.IsNil() {
			return reflect.Value{}, false
		}
		structVal = structVal.Elem()
	}
	if structVal.Kind() != reflect.Struct {
		return reflect.Value{}, false
	}
	typ := structVal.Type()
	// 1. 直接匹配当前层字段
	for i := 0; i < structVal.NumField(); i++ {
		sf := typ.Field(i)
		if sf.PkgPath != "" && !sf.Anonymous {
			continue
		}
		if strings.EqualFold(sf.Name, name) {
			return structVal.Field(i), true
		}
	}
	// 2. 递归查找匿名内嵌结构体（如 rest.RestConf -> service.ServiceConf -> Telemetry）
	for i := 0; i < structVal.NumField(); i++ {
		sf := typ.Field(i)
		if !sf.Anonymous {
			continue
		}
		if found, ok := findStructFieldCaseInsensitive(structVal.Field(i), name); ok {
			return found, true
		}
	}
	return reflect.Value{}, false
}

func resolveFieldByPath(root reflect.Value, dotPath string) (reflect.Value, bool) {
	cur := root
	for _, seg := range strings.Split(dotPath, ".") {
		next, ok := findStructFieldCaseInsensitive(cur, seg)
		if !ok {
			return reflect.Value{}, false
		}
		cur = next
	}
	return cur, cur.IsValid() && cur.CanSet()
}

func setStringByPath(root reflect.Value, dotPath string, val string) {
	if f, ok := resolveFieldByPath(root, dotPath); ok && f.Kind() == reflect.String {
		f.SetString(val)
	}
}

func setBoolEnvByPath(root reflect.Value, dotPath, envName string) {
	raw, exists := os.LookupEnv(envName)
	if !exists {
		return
	}
	value, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return
	}
	if f, ok := resolveFieldByPath(root, dotPath); ok {
		if f.Kind() == reflect.Ptr && f.Type().Elem().Kind() == reflect.Bool {
			f.Set(reflect.New(f.Type().Elem()))
			f.Elem().SetBool(value)
		} else if f.Kind() == reflect.Bool {
			f.SetBool(value)
		}
	}
}

func setIntByPath(root reflect.Value, dotPath string, val int64) {
	if f, ok := resolveFieldByPath(root, dotPath); ok {
		switch f.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			f.SetInt(val)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			if val >= 0 {
				f.SetUint(uint64(val))
			}
		}
	}
}

func setStringSliceByPath(root reflect.Value, dotPath string, vals []string) {
	if f, ok := resolveFieldByPath(root, dotPath); ok && f.Kind() == reflect.Slice && f.Type().Elem().Kind() == reflect.String {
		cp := make([]string, len(vals))
		copy(cp, vals)
		f.Set(reflect.ValueOf(cp))
	}
}

// MergeYAMLConfigs 按顺序将多份 YAML 配置文本执行大小写无关的 Map 深度合并（Deep Merge），
// 后面的配置层级会递归覆盖前面的同名键（标量与切片直接覆盖，嵌套 Map 递归合并），最终输出合并后的 YAML 字节流。
func MergeYAMLConfigs(yamlDocs ...string) ([]byte, error) {
	merged, err := mergeYAMLConfigMaps(yamlDocs...)
	if err != nil {
		return nil, err
	}
	out, err := yaml.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("marshal merged yaml failed: %w", err)
	}
	return out, nil
}

func mergeYAMLConfigMaps(yamlDocs ...string) (map[string]any, error) {
	merged := make(map[string]any)
	for idx, doc := range yamlDocs {
		trimmed := strings.TrimSpace(doc)
		if trimmed == "" {
			continue
		}
		var current map[string]any
		if err := yaml.Unmarshal([]byte(trimmed), &current); err != nil {
			return nil, fmt.Errorf("unmarshal yaml document #%d failed: %w", idx+1, err)
		}
		if len(current) == 0 {
			continue
		}
		deepMergeMapCaseInsensitive(merged, current)
	}
	return merged, nil
}

// deepMergeMapCaseInsensitive 将 src 递归合并至 dst，对同层键名采用大小写不敏感匹配以避免大小写差异产生重复键。
func deepMergeMapCaseInsensitive(dst, src map[string]any) {
	for srcKey, srcVal := range src {
		existingKey, exists := findCaseInsensitiveKey(dst, srcKey)
		if !exists {
			dst[srcKey] = normalizeYAMLMapValue(srcVal)
			continue
		}

		dstMap, dstIsMap := toStringAnyMap(dst[existingKey])
		srcMap, srcIsMap := toStringAnyMap(srcVal)
		if dstIsMap && srcIsMap {
			deepMergeMapCaseInsensitive(dstMap, srcMap)
			dst[existingKey] = dstMap
			continue
		}

		// 若新键与旧键仅大小写不同，更新为后者覆盖值（保留原有规范键名或替换为新值）
		delete(dst, existingKey)
		dst[srcKey] = normalizeYAMLMapValue(srcVal)
	}
}

func findCaseInsensitiveKey(m map[string]any, target string) (string, bool) {
	if _, exact := m[target]; exact {
		return target, true
	}
	for k := range m {
		if strings.EqualFold(k, target) {
			return k, true
		}
	}
	return "", false
}

func toStringAnyMap(v any) (map[string]any, bool) {
	if v == nil {
		return nil, false
	}
	switch typed := v.(type) {
	case map[string]any:
		return typed, true
	case map[any]any:
		converted := make(map[string]any, len(typed))
		for k, val := range typed {
			converted[fmt.Sprint(k)] = normalizeYAMLMapValue(val)
		}
		return converted, true
	default:
		return nil, false
	}
}

func normalizeYAMLMapValue(v any) any {
	if m, ok := toStringAnyMap(v); ok {
		normalized := make(map[string]any, len(m))
		for k, val := range m {
			normalized[k] = normalizeYAMLMapValue(val)
		}
		return normalized
	}
	if slice, ok := v.([]any); ok {
		out := make([]any, len(slice))
		for i, item := range slice {
			out[i] = normalizeYAMLMapValue(item)
		}
		return out
	}
	return v
}

// deduceDataID 根据文件提示名（如 gateway -> gateway-api.yaml）尝试推导候选 DataID。
func deduceCandidateDataIDs(serviceNameHint string) []string {
	if serviceNameHint == "" {
		return nil
	}
	primary := normalizeDataID(serviceNameHint)
	candidates := []string{primary}
	base := strings.TrimSuffix(strings.TrimSuffix(primary, ".yaml"), ".yml")
	if !strings.HasSuffix(base, "-api") {
		candidates = append(candidates, base+"-api.yaml")
	}
	return candidates
}

// LoadConfig 通用配置加载入口：
// 1. 优先尝试从环境变量探测 Nacos 连接 (NACOS_HOST / NACOS_ADDR)，若探测成功直接向 Nacos 尝试拉取（含 SharedConfigs 公共配置合并）；
// 2. 若未配置环境变量探测或从 Nacos 拉取失败，且 file 路径存在，则作为本地 YAML 配置加载；
// 3. 若本地配置中声明了有效的 NacosConfig，则自动以 Nacos 远程配置（SharedConfigs + DataID 深度合并）无缝覆盖本地配置，并回填 Nacos 连接信息；
// 4. 若 Nacos 探测成功且加载成功，将配置回填并直接返回。
func LoadConfig(ctx context.Context, file string, target any, opts ...Option) error {
	loader := NewLoader(opts...)
	defer loader.Close()

	// 1. 优先检查环境变量中是否有全局 Nacos 启动指引
	var serviceNameHint string
	if file != "" {
		baseName := filepath.Base(file)
		serviceNameHint = strings.TrimSuffix(baseName, filepath.Ext(baseName))
	}

	envNC, hasEnvNacos := DetectNacosConfigFromEnv("")
	if hasEnvNacos {
		explicitEnvDataID := strings.TrimSpace(os.Getenv(EnvNacosDataID)) != ""
		var candidates []string
		if explicitEnvDataID && envNC.DataID != "" {
			candidates = []string{envNC.DataID}
		} else {
			if name := inferServiceNameFromTarget(target); name != "" {
				candidates = append(candidates, normalizeDataID(name))
			}
			for _, c := range deduceCandidateDataIDs(serviceNameHint) {
				candidates = append(candidates, c)
			}
		}

		for _, candidateID := range candidates {
			tryNC := envNC
			tryNC.DataID = candidateID
			if err := loader.LoadFromNacos(ctx, tryNC, target); err == nil {
				return nil
			}
		}
		if len(candidates) > 0 {
			envNC.DataID = candidates[0]
		}
		// 若环境变量 Nacos 拉取失败，继续尝试本地文件回退
	}

	// 2. 本地文件优先解析 / 回退解析
	var localLoaded bool
	type nacosHolder interface {
		GetNacos() NacosConfig
	}

	if file != "" {
		if rawBytes, err := os.ReadFile(file); err == nil {
			// 先使用 conf.LoadConfigFromYamlBytes 解析薄层引导配置（支持 go-zero 大小写无关匹配且免除业务必填字段阻塞）
			type bootstrapEnvelope struct {
				Name  string      `json:"name,optional"`
				Nacos NacosConfig `json:"nacos,optional"`
			}
			var probe bootstrapEnvelope
			_ = conf.LoadConfigFromYamlBytes(rawBytes, &probe)

			nc := probe.Nacos
			probeName := strings.TrimSpace(probe.Name)

			if len(nc.ServerConfigs) > 0 {
				if nc.DataID == "" {
					if probeName != "" {
						nc.DataID = normalizeDataID(probeName)
					} else if name := inferServiceNameFromTarget(target); name != "" {
						nc.DataID = normalizeDataID(name)
					} else if serviceNameHint != "" {
						nc.DataID = normalizeDataID(serviceNameHint)
					}
				} else {
					nc.DataID = normalizeDataID(nc.DataID)
				}

				if nc.DataID != "" {
					if err := loader.LoadFromNacos(ctx, nc, target); err != nil {
						return fmt.Errorf("load from embedded nacos config failed: %w", err)
					}
					return nil
				}
			}

			if err := conf.Load(file, target); err != nil {
				return fmt.Errorf("load local config file %s failed: %w", file, err)
			}
			ApplyEnvOverrides(target)
			localLoaded = true
		}
	}

	// 3. 兼容调用方在传入 target 前已在结构体内存中预置 NacosConfig 的场景
	if holder, ok := target.(nacosHolder); ok {
		nc := holder.GetNacos()
		if len(nc.ServerConfigs) > 0 {
			if nc.DataID == "" {
				name := inferServiceNameFromTarget(target)
				if name != "" {
					nc.DataID = normalizeDataID(name)
				} else if serviceNameHint != "" {
					nc.DataID = normalizeDataID(serviceNameHint)
				}
			} else {
				nc.DataID = normalizeDataID(nc.DataID)
			}
			if nc.DataID != "" {
				if err := loader.LoadFromNacos(ctx, nc, target); err != nil {
					return fmt.Errorf("load from embedded nacos config failed: %w", err)
				}
				return nil
			}
		}
	}

	if localLoaded {
		return nil
	}

	if hasEnvNacos {
		return fmt.Errorf("load config failed: failed to load from nacos (%s, dataId: %s) and local file %q not found",
			envNC.ServerConfigs[0].IPAddr, envNC.DataID, file)
	}

	if file == "" {
		return fmt.Errorf("load config failed: no config file specified and no nacos environment found")
	}

	return fmt.Errorf("load config failed: config file %s not found", file)
}

// LoadFromNacos 从 Nacos 配置中心拉取配置内容（按 SharedConfigs -> DataID 顺序深度合并）并反序列化至 target 结构体中。
// 加载成功后自动将引导阶段的 Nacos 连接参数回填至 target，保障服务注册与动态发现可用。
func (l *Loader) LoadFromNacos(ctx context.Context, nc NacosConfig, target any) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	if err := l.ensureClient(nc); err != nil {
		return err
	}

	group := nc.Group
	if group == "" {
		group = DefaultGroup
	}
	nc.Group = group

	var yamlDocs []string
	seen := make(map[string]struct{})

	// 1. 按顺序拉取公共共享配置文件
	for _, rawSharedID := range nc.SharedConfigs {
		if err := ctx.Err(); err != nil {
			return err
		}
		sharedID := normalizeDataID(rawSharedID)
		if sharedID == "" || sharedID == normalizeDataID(nc.DataID) {
			continue
		}
		if _, dup := seen[sharedID]; dup {
			continue
		}
		seen[sharedID] = struct{}{}

		optional := nc.isOptionalSharedConfig(sharedID)
		sharedContent, err := l.client.GetConfig(vo.ConfigParam{
			DataId: sharedID,
			Group:  group,
		})
		if err != nil {
			if optional && isConfigNotFoundErr(err) {
				continue
			}
			return fmt.Errorf("get shared config from nacos failed (dataId: %s, group: %s): %w", sharedID, group, err)
		}
		if strings.TrimSpace(sharedContent) == "" {
			if optional {
				continue
			}
			return fmt.Errorf("empty shared config content received from nacos (dataId: %s, group: %s)", sharedID, group)
		}
		yamlDocs = append(yamlDocs, sharedContent)
	}

	// 2. 拉取当前微服务的专属配置文件
	primaryID := normalizeDataID(nc.DataID)
	nc.DataID = primaryID
	if err := ctx.Err(); err != nil {
		return err
	}
	content, err := l.client.GetConfig(vo.ConfigParam{
		DataId: primaryID,
		Group:  group,
	})
	if err != nil {
		return fmt.Errorf("get config from nacos failed (dataId: %s, group: %s): %w", primaryID, group, err)
	}

	if strings.TrimSpace(content) == "" {
		return fmt.Errorf("empty config content received from nacos (dataId: %s, group: %s)", primaryID, group)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	yamlDocs = append(yamlDocs, content)

	// 3. 若存在多份配置集，执行深度合并后统一交由 go-zero conf 校验并反序列化
	var finalBytes []byte
	if nc.strictServiceName != "" {
		merged, mergeErr := mergeYAMLConfigMaps(yamlDocs...)
		if mergeErr != nil {
			return fmt.Errorf("Nacos 公共配置或服务配置的 YAML 无效 (dataId: %s, group: %s)", nc.DataID, nc.Group)
		}
		if nacosKey, found := findCaseInsensitiveKey(merged, "Nacos"); found {
			delete(merged, nacosKey)
		}
		nc.rpcSecurityGroup = ""
		if key, found := findCaseInsensitiveKey(merged, "RPCSecurityGroup"); found {
			group, valid := merged[key].(string)
			if !valid || !nacosRPCGroup.MatchString(group) {
				return errors.New("Nacos RPCSecurityGroup 必须是有效的分组名称")
			}
			nc.rpcSecurityGroup = group
			delete(merged, key)
		}
		applySecretEnv(merged)
		encoded, encodeErr := yaml.Marshal(merged)
		if encodeErr != nil {
			return fmt.Errorf("无法合成 Nacos 配置 (dataId: %s, group: %s)", nc.DataID, nc.Group)
		}
		finalBytes = encoded
	} else if len(yamlDocs) == 1 {
		finalBytes = []byte(content)
	} else {
		mergedBytes, mergeErr := MergeYAMLConfigs(yamlDocs...)
		if mergeErr != nil {
			return fmt.Errorf("merge nacos shared and service configs failed: %w", mergeErr)
		}
		finalBytes = mergedBytes
	}

	if err := conf.LoadConfigFromYamlBytes(finalBytes, target); err != nil {
		if nc.strictServiceName != "" {
			return fmt.Errorf("Nacos 配置格式或字段无效 (dataId: %s, group: %s)", nc.DataID, nc.Group)
		}
		return err
	}
	if nc.strictServiceName != "" && inferServiceNameFromTarget(target) != nc.strictServiceName {
		return fmt.Errorf("Nacos 业务配置与服务 %s 不匹配 (dataId: %s, group: %s)", nc.strictServiceName, nc.DataID, nc.Group)
	}

	// 4. 回填引导阶段的 NacosConfig，避免远端 YAML 未重复书写 Nacos 节点导致服务注册与发现失效，并应用云原生环境变量覆盖
	backfillNacosConfig(target, nc)
	if nc.strictServiceName == "" {
		ApplyEnvOverrides(target)
	}
	return nil
}

// ListenConfig 注册配置热变更监听器。
// 当配置了 SharedConfigs 时，会同时监听所有公共配置集与服务专属 DataID 的变更并回调 onChange 函数。
func (l *Loader) ListenConfig(nc NacosConfig, onChange func(namespace, group, dataId, data string)) error {
	l.mu.Lock()
	clientErr := l.ensureClient(nc)
	client := l.client
	l.mu.Unlock()
	if clientErr != nil {
		return clientErr
	}

	group := nc.Group
	if group == "" {
		group = DefaultGroup
	}

	seen := make(map[string]struct{})
	for _, rawSharedID := range nc.SharedConfigs {
		sharedID := normalizeDataID(rawSharedID)
		if sharedID == "" {
			continue
		}
		if _, dup := seen[sharedID]; dup {
			continue
		}
		seen[sharedID] = struct{}{}
		if err := client.ListenConfig(vo.ConfigParam{
			DataId:   sharedID,
			Group:    group,
			OnChange: onChange,
		}); err != nil {
			return fmt.Errorf("listen shared config failed (dataId: %s, group: %s): %w", sharedID, group, err)
		}
	}

	primaryID := normalizeDataID(nc.DataID)
	if primaryID != "" {
		if _, dup := seen[primaryID]; !dup {
			if err := client.ListenConfig(vo.ConfigParam{
				DataId:   primaryID,
				Group:    group,
				OnChange: onChange,
			}); err != nil {
				return fmt.Errorf("listen config failed (dataId: %s, group: %s): %w", primaryID, group, err)
			}
		}
	}

	return nil
}

func (l *Loader) ensureClient(nc NacosConfig) error {
	if l.closed {
		return errors.New("Nacos 配置加载器已关闭")
	}
	if l.client != nil {
		return nil
	}
	client, err := CreateNacosClient(nc)
	if err != nil {
		return fmt.Errorf("create nacos client failed: %w", err)
	}
	l.client = client
	l.owned = true
	return nil
}

// CancelListenConfig 取消已注册的公共共享配置集与服务专属配置集的动态变更监听。
func (l *Loader) CancelListenConfig(nc NacosConfig) error {
	l.mu.RLock()
	client := l.client
	l.mu.RUnlock()
	if client == nil {
		return nil
	}

	group := nc.Group
	if group == "" {
		group = DefaultGroup
	}

	var firstErr error
	seen := make(map[string]struct{})
	for _, rawSharedID := range nc.SharedConfigs {
		sharedID := normalizeDataID(rawSharedID)
		if sharedID == "" {
			continue
		}
		if _, dup := seen[sharedID]; dup {
			continue
		}
		seen[sharedID] = struct{}{}
		if err := client.CancelListenConfig(vo.ConfigParam{
			DataId: sharedID,
			Group:  group,
		}); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	primaryID := normalizeDataID(nc.DataID)
	if primaryID != "" {
		if _, dup := seen[primaryID]; !dup {
			if err := client.CancelListenConfig(vo.ConfigParam{
				DataId: primaryID,
				Group:  group,
			}); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}
