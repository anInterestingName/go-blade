// Package config 定义积分商城的运行配置与启动校验。
package config

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/rest"
)

// Config 定义商城的必需依赖及显式可选组件。
type Config struct {
	rest.RestConf
	// OperatingTenantID 是唯一经营租户，无缺省值。
	OperatingTenantID string `json:"operatingTenantID,optional"`
	// RpcServer 是商城 RPC 监听配置。
	RpcServer rpc.ServerConfig `json:"rpcServer,optional"`
	// System 是实时身份与权限服务的地址。
	System rpc.ClientConfig `json:"system,optional"`
	// Resource 是可选私有资料服务，未配置时关闭资料发布与下载。
	Resource *rpc.ClientConfig `json:"resource,optional"`
	// Settings 配置商城调用 System 运行时设置所需的凭证。
	Settings *RuntimeSettingsConfig `json:"settings,optional"`
	// AccountRoster 配置读取经营租户用户目录和自动开户的服务凭证。
	AccountRoster *RuntimeSettingsConfig `json:"accountRoster,optional"`
	// FulfillmentProviders 是可信交付方注册表，键为成交后仍可解析的稳定标识。
	FulfillmentProviders map[string]FulfillmentProvider `json:"fulfillmentProviders,optional"`
	// CardActiveKeyVersion 指定当前写入加密密钥版本。
	CardActiveKeyVersion string `json:"cardActiveKeyVersion,optional"`
	// CardKeys 保存Base64编码的独立持久32字节密钥环，只从安全配置注入。
	CardKeys map[string]string `json:"cardKeys,optional"`
	// CardHashKey 是独立持久盲索引密钥，不随加密密钥轮换。
	CardHashKey string `json:"cardHashKey,optional"`
	// CardKeyringFile 供使用受保护部署文件的环境提供卡密密钥。
	CardKeyringFile string `json:"cardKeyringFile,optional"`
	// PaymentKeyringFile 指向受保护的支付专用密钥环文件，缺省关闭买家充值。
	PaymentKeyringFile string `json:"paymentKeyringFile,optional"`
	// PaymentKeyring 保存配置中心内联提供的支付专用密钥环，与 PaymentKeyringFile 互斥。
	PaymentKeyring *PaymentKeyringConfig `json:"paymentKeyring,optional"`
	// PaymentNotifyOrigin 是未保存支付地址时读取的 Gateway 公网 HTTPS 源站。
	PaymentNotifyOrigin string `json:"paymentNotifyOrigin,optional"`
	// PaymentReturnURL 是未保存支付地址时读取的 Saber 充值结果页。
	PaymentReturnURL string `json:"paymentReturnURL,optional"`
	// DB 是必需的业务库连接，商城应用统一使用 UTC。
	DB database.Config `json:"db,optional"`
	// Redis 仅显式启用时初始化。
	Redis redis.Config `json:"redis,optional"`
	// MQ 仅显式启用时创建 Broker 与 Outbox Relay。
	MQ mq.Config `json:"mq,optional"`
	// Nacos 是可选配置中心。
	Nacos pkgconfig.NacosConfig `json:"nacos,optional"`
}

// VPNProviderCode 是 VPN 履约交付方的固定注册标识。
const VPNProviderCode = "vpn"

// PaymentKeyringConfig 定义配置中心内联提供的支付凭据专用密钥环。
type PaymentKeyringConfig struct {
	// Active 是用于加密新凭据的密钥标识。
	Active string `json:"active,optional"`
	// Keys 为密钥标识到标准 Base64 编码 32 字节密钥的映射。
	Keys map[string]string `json:"keys,optional"`
}

// RuntimeSettingsConfig 定义读取商城运行时设置的服务身份。
type RuntimeSettingsConfig struct {
	// Caller 是 System 已授权的调用方名称，默认为 service-commerce。
	Caller string `json:"caller,optional"`
	// Credential 是配置中心提供的 System 设置读取专用凭证。
	Credential string `json:"credential,optional"`
	// CredentialFile 保存 System 设置读取专用凭证。
	CredentialFile string `json:"credentialFile,optional"`
}

// ResolveCaller 返回实际用于向 System 认证的服务名称。
func (c RuntimeSettingsConfig) ResolveCaller() string {
	if caller := strings.TrimSpace(c.Caller); caller != "" {
		return caller
	}
	return "service-commerce"
}

// FulfillmentProvider 描述一个交付方的内网地址、租户授权及销售开关。
type FulfillmentProvider struct {
	// Name 是运营选择交付方时看到的名称。
	Name string
	// RPC 是统一履约服务地址。
	RPC rpc.ClientConfig
	// TenantIDs 是允许访问该交付方的租户。
	TenantIDs []string
	// Credential 是配置中心提供的履约调用凭证。
	Credential string `json:"credential,optional"`
	// CredentialFile 保存内网调用凭证，由部署环境安全注入。
	CredentialFile string `json:"credentialFile,optional"`
	// SalesEnabled 控制其他交付方的新销售，对 VPN 保留旧版本 YAML 回退兼容。
	SalesEnabled bool `json:"salesEnabled,optional"`
}

var (
	tenantPattern   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,12}$`)
	providerPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
)

// GetNacos 返回可选配置中心定义。
func (c Config) GetNacos() pkgconfig.NacosConfig { return c.Nacos }

// ConfigureNacosUpstreams 按服务名配置系统、资料和已登记的 VPN 履约连接。
func (c *Config) ConfigureNacosUpstreams() {
	c.System = c.System.ForService("system")
	if c.Resource != nil {
		if c.Resource.Enabled != nil && !*c.Resource.Enabled {
			c.Resource = nil
		} else {
			resource := c.Resource.ForService("resource")
			c.Resource = &resource
		}
	}
	if provider, ok := c.FulfillmentProviders[VPNProviderCode]; ok {
		provider.RPC = provider.RPC.ForService("vpn")
		c.FulfillmentProviders[VPNProviderCode] = provider
	}
}

// Validate 在连接任何外部依赖前检查必需配置，不生成临时密钥。
func (c Config) Validate() error {
	if err := recharge.ValidateURLs(c.PaymentNotifyOrigin, c.PaymentReturnURL); err != nil {
		return err
	}
	if c.PaymentKeyringFile != "" && c.PaymentKeyring != nil {
		return errors.New("commerce payment keyring file cannot be combined with inline payment keyring")
	}
	if !tenantPattern.MatchString(c.OperatingTenantID) {
		return errors.New("commerce requires an explicit operating tenant")
	}
	if err := c.DB.Validate(); err != nil {
		return fmt.Errorf("commerce business database: %w", err)
	}
	if c.RpcServer.ListenOn == "" || c.System.Target == "" {
		return errors.New("commerce requires RPC listener and System upstream")
	}
	if c.MQ.Enabled != nil && *c.MQ.Enabled {
		if c.MQ.Driver != mq.DriverRedis && c.MQ.Driver != mq.DriverKafka {
			return errors.New("commerce MQ requires an explicit durable driver")
		}
		if c.MQ.Driver == mq.DriverRedis && (c.Redis.Enabled == nil || !*c.Redis.Enabled) {
			return errors.New("commerce Redis MQ requires explicitly enabled Redis")
		}
	}
	if c.Resource != nil && c.Resource.Target == "" {
		return errors.New("commerce Resource requires an upstream target")
	}
	if _, registered := c.FulfillmentProviders[VPNProviderCode]; registered && c.Settings == nil {
		return errors.New("commerce VPN provider requires runtime settings")
	}
	if c.Settings != nil && (c.Settings.Credential != "" || c.Settings.CredentialFile != "") {
		if _, err := rpc.ResolveServiceCredential(c.Settings.Credential, c.Settings.CredentialFile); err != nil {
			return errors.New("commerce runtime settings credential is unavailable or invalid")
		}
	}
	if c.AccountRoster != nil && (c.AccountRoster.Credential != "" || c.AccountRoster.CredentialFile != "") {
		if _, err := rpc.ResolveServiceCredential(c.AccountRoster.Credential, c.AccountRoster.CredentialFile); err != nil {
			return err
		}
	}
	for code, provider := range c.FulfillmentProviders {
		oauthVPN := code == VPNProviderCode && provider.RPC.Target == "nacos:///service-vpn" && provider.Credential == "" && provider.CredentialFile == ""
		if !providerPattern.MatchString(code) || provider.Name == "" || provider.RPC.Target == "" || len(provider.TenantIDs) == 0 || (!oauthVPN && (provider.Credential == "") == (provider.CredentialFile == "")) || (code == VPNProviderCode && len(c.Nacos.ServerConfigs) != 0 && !oauthVPN) {
			return errors.New("commerce fulfillment provider configuration is incomplete")
		}
		for _, tenant := range provider.TenantIDs {
			if !tenantPattern.MatchString(tenant) {
				return errors.New("commerce fulfillment provider tenant is invalid")
			}
		}
	}
	return nil
}

// LoadCardKeyring 读取独立密钥文件，拒绝与内联密钥混用且不在错误中输出文件内容。
func (c *Config) LoadCardKeyring() error {
	if c.CardKeyringFile == "" {
		return nil
	}
	if c.CardActiveKeyVersion != "" || len(c.CardKeys) != 0 || c.CardHashKey != "" {
		return errors.New("commerce keyring file cannot be combined with inline card keys")
	}
	var keyring struct {
		CardActiveKeyVersion string
		CardKeys             map[string]string
		CardHashKey          string
	}
	if err := conf.Load(c.CardKeyringFile, &keyring); err != nil || keyring.CardActiveKeyVersion == "" || len(keyring.CardKeys) == 0 || keyring.CardHashKey == "" {
		return errors.New("commerce card keyring file is unavailable or incomplete")
	}
	c.CardActiveKeyVersion, c.CardKeys, c.CardHashKey = keyring.CardActiveKeyVersion, keyring.CardKeys, keyring.CardHashKey
	return nil
}
