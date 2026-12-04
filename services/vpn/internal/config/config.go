// Package config 定义 VPN 服务是否启用、监听、面板及内部 RPC 配置。
package config

import (
	"errors"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/rpc"
	"github.com/zeromicro/go-zero/rest"
)

// Config 是 VPN 服务的独立启动配置。
type Config struct {
	rest.RestConf
	// Enabled 控制是否启动 VPN 服务。
	Enabled bool `json:",optional"`
	// Nacos 定位配置中心并注册服务实例。
	Nacos pkgconfig.NacosConfig `json:",optional"`
	// RpcServer 声明面向 Gateway 的 gRPC 监听。
	RpcServer rpc.ServerConfig `json:",optional"`

	// Upstreams 配置 System 实时权限查询连接。
	Upstreams UpstreamConfig `json:",optional"`
	// Panel 仅用于兼容旧部署及回退期间的固定 HK 客户端。
	Panel PanelConfig `json:",optional"`
	// PanelStore 配置数据库面板管理及允许的出站地址。
	PanelStore *PanelStoreConfig `json:",optional"`
	// InventoryEnabled 启用持久化账户查询和平台认领入口。
	InventoryEnabled bool `json:",optional"`
	// AccountWritesEnabled 显式启用面板账户写入。
	AccountWritesEnabled bool `json:",optional"`
	// CommerceFulfillment 启用主 RPC 入口上的商城履约契约。
	CommerceFulfillment *CommerceFulfillmentConfig `json:",optional"`
	// Settings 配置 VPN 从 System 读取运行时受管设置的调用方身份与凭证。
	Settings *RuntimeSettingsConfig `json:",optional"`
	// CreateProtocol 声明受控创建时采用的已启用面板协议。
	CreateProtocol string `json:",optional"`
	// DB 为账户绑定提供业务数据持久化。
	DB database.Config `json:",optional"`
}

// RuntimeSettingsConfig 定义 VPN 服务调用 System 运行时设置契约的凭据配置。
type RuntimeSettingsConfig struct {
	// Caller 调用方唯一服务标识，未配置时默认使用 "service-vpn"。
	Caller string `json:",optional"`
	// Credential 是配置中心提供的 32 字节 Base64URL 服务凭证。
	Credential string `json:",optional"`
	// CredentialFile 32 字节 Base64URL 服务凭证文件路径。
	CredentialFile string `json:",optional"`
}

// ResolveCaller 返回规范化后的调用方服务标识。
func (c RuntimeSettingsConfig) ResolveCaller() string {
	if trimmed := strings.TrimSpace(c.Caller); trimmed != "" {
		return trimmed
	}
	return "service-vpn"
}

// CommerceFulfillmentConfig 定义 VPN 履约可服务的租户。
type CommerceFulfillmentConfig struct {
	// TenantIDs 明确允许调用履约方法的租户。
	TenantIDs []string
}

// UpstreamConfig 定义身份授权 RPC 的地址与凭据。
type UpstreamConfig struct {
	// System 是 System 的静态地址或 Nacos 目标。
	System rpc.ClientConfig `json:",optional"`
}

// PanelConfig 定义固定的 HTTPS 面板和部署凭据引用。
type PanelConfig struct {
	// Origin 是只含主机和可选端口的 HTTPS 源站。
	Origin string `json:",optional"`
	// CredentialsFile 引用部署挂载的 JSON 用户名和密码。
	CredentialsFile string `json:",optional"`
	// CAFile 可额外信任部署提供的上游 CA。
	CAFile string `json:",optional"`
	// ProxyURL 显式指定用于 HTTPS 面板请求的无凭据 HTTP 或 HTTPS 代理。
	ProxyURL string `json:",optional"`
	// Timeout 是一次完整面板操作的超时时间，涵盖登录及读取。
	Timeout time.Duration `json:",optional"`
}

// PanelStoreConfig 定义由部署方维护的版本密钥、出站地址和传输策略。
type PanelStoreConfig struct {
	// KeyFile 是部署挂载的版本密钥文件。
	KeyFile string `json:",optional"`
	// KeyringJSON 是配置中心提供的版本密钥，格式与 KeyFile 的 JSON 内容一致。
	KeyringJSON string `json:",optional"`
	// AllowedOrigins 是逐一批准的 HTTPS 源站。
	AllowedOrigins []string `json:",optional"`
	// CAFile 是可选的上游 CA 文件。
	CAFile string `json:",optional"`
	// ProxyURL 是部署方控制的显式出站代理。
	ProxyURL string `json:",optional"`
	// Timeout 是单次面板操作总时限。
	Timeout time.Duration `json:",optional"`
}

// ApprovesOrigin 校验 HTTPS 源站与部署允许列表完全匹配。
func (c PanelStoreConfig) ApprovesOrigin(origin string) bool {
	return validEndpoint(origin, "https") && slices.ContainsFunc(c.AllowedOrigins, func(allowed string) bool {
		return strings.EqualFold(strings.TrimSuffix(allowed, "/"), strings.TrimSuffix(origin, "/"))
	})
}

// GetNacos 返回统一配置入口和服务发现所需的 Nacos 配置。
func (c Config) GetNacos() pkgconfig.NacosConfig { return c.Nacos }

// Validate 校验启用 VPN 所需的监听、上游和凭据引用。
func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.Host == "" || c.Port < 1 || c.Port > 65535 || !tcpAddress(c.RpcServer.ListenOn, true) {
		return errors.New("VPN HTTP 或 gRPC 监听配置无效")
	}
	target := c.Upstreams.System.Target
	if !tcpAddress(target, false) && (target != "nacos:///service-system" || len(c.Nacos.ServerConfigs) == 0) {
		return errors.New("VPN System 上游地址无效")
	}
	if c.InventoryEnabled || c.PanelStore != nil {
		if err := c.DB.Validate(); err != nil {
			return err
		}
	}
	if c.InventoryEnabled {
		if (c.DB.EnableTenant != nil && !*c.DB.EnableTenant) || (c.DB.EnableAudit != nil && !*c.DB.EnableAudit) {
			return errors.New("VPN 账户管理需要租户及审计数据权限插件")
		}
	}
	if c.AccountWritesEnabled {
		if !c.InventoryEnabled {
			return errors.New("VPN 账户写入需要启用账户管理")
		}
		if c.PanelStore == nil && !ValidCreateProtocol(c.CreateProtocol) {
			return errors.New("VPN 账户写入须配置面板创建协议")
		}
	}
	if f := c.CommerceFulfillment; f != nil {
		if c.PanelStore == nil || !c.AccountWritesEnabled || !c.InventoryEnabled || c.Settings == nil || len(f.TenantIDs) == 0 {
			return errors.New("VPN 商城履约需要账户写入、数据库面板、运行时设置及租户授权")
		}
		for _, tid := range f.TenantIDs {
			if len(tid) == 0 || len(tid) > 12 || strings.ContainsFunc(tid, func(r rune) bool {
				return !(r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-')
			}) {
				return errors.New("VPN 商城履约租户无效")
			}
		}
	}
	if s := c.Settings; s != nil && s.Credential != "" && strings.TrimSpace(s.CredentialFile) != "" {
		return errors.New("VPN 运行时设置需要单一服务凭证来源")
	}
	if c.PanelStore != nil {
		store := c.PanelStore
		if (strings.TrimSpace(store.KeyFile) == "") == (strings.TrimSpace(store.KeyringJSON) == "") || len(store.AllowedOrigins) == 0 {
			return errors.New("VPN 面板管理需要凭据密钥及出站允许列表")
		}
		for _, origin := range store.AllowedOrigins {
			if !validEndpoint(origin, "https") {
				return errors.New("VPN 面板出站允许列表包含无效源站")
			}
		}
		return (PanelConfig{Origin: store.AllowedOrigins[0], ProxyURL: store.ProxyURL, Timeout: store.Timeout}).ValidateTransport()
	}
	return c.Panel.Validate()
}

// ValidCreateProtocol 校验账户创建支持的 Marzban 协议。
func ValidCreateProtocol(protocol string) bool {
	return slices.Contains([]string{"vless", "vmess", "trojan"}, protocol)
}

// Validate 校验固定面板源站、显式代理和采样超时。
func (c PanelConfig) Validate() error {
	if strings.TrimSpace(c.CredentialsFile) == "" {
		return errors.New("VPN 面板缺少凭据文件引用")
	}
	return c.ValidateTransport()
}

// ValidateTransport 校验 HTTPS 源站、代理及超时。
func (c PanelConfig) ValidateTransport() error {
	if !validEndpoint(c.Origin, "https") {
		return errors.New("VPN 面板须配置固定 HTTPS 源站")
	}
	if c.ProxyURL != "" && !validEndpoint(c.ProxyURL, "http", "https") {
		return errors.New("VPN 面板代理须使用无凭据的 HTTP 或 HTTPS 地址")
	}
	if c.Timeout < 0 {
		return errors.New("VPN 面板采样超时不能为负数")
	}
	return nil
}

func validEndpoint(raw string, schemes ...string) bool {
	u, err := url.Parse(raw)
	return err == nil && slices.Contains(schemes, u.Scheme) && u.Hostname() != "" &&
		u.User == nil && u.Opaque == "" && (u.Path == "" || u.Path == "/") && u.RawPath == "" &&
		!u.ForceQuery && u.RawQuery == "" && !strings.Contains(raw, "#") &&
		(u.Port() == "" || tcpAddress(u.Host, false))
}

func tcpAddress(address string, listening bool) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || (!listening && host == "") || strings.ContainsAny(host, "/?#@ \t\r\n") {
		return false
	}
	number, err := strconv.Atoi(port)
	return err == nil && number > 0 && number <= 65535
}

// ConfigureNacosUpstreams 使用逻辑服务名配置 System 访问。
func (c *Config) ConfigureNacosUpstreams() {
	c.Upstreams.System = c.Upstreams.System.ForService("system")
}
