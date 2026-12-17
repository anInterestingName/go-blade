// Package config 定义资源与附件管理微服务的配置模型。
package config

import (
	"fmt"
	"os"
	"strings"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/serviceboot"
)

// Config 包含 resource 微服务运行所需的全部配置。
type Config struct {
	pkgconfig.BaseServiceConfig
	serviceboot.RPCServiceConfig

	// CryptoMasterKey 是资源服务用于加密存储第三方 OSS 凭据的主密钥（支持环境变量 BLADE_CRYPTO_MASTER_KEY 覆盖）。
	CryptoMasterKey string `json:"cryptoMasterKey,optional"`
	// CommerceDownloadKey 已废弃忽略（REQ-2026-058 起私有资料统一改用 S3/MinIO 预签名直链，仅保留字段兼容历史 YAML）。
	CommerceDownloadKey string     `json:"commerceDownloadKey,optional"`
	OSS                 oss.Config `json:"oss,optional"`
}

// ResolveCryptoMasterKey 返回资源服务加密主密钥（环境变量 BLADE_CRYPTO_MASTER_KEY 优先覆盖配置文件 CryptoMasterKey）。
func (c Config) ResolveCryptoMasterKey() string {
	if envKey := strings.TrimSpace(os.Getenv(crypto.EnvMasterKey)); envKey != "" {
		return envKey
	}
	return strings.TrimSpace(c.CryptoMasterKey)
}

// EffectiveProfile 按 APP_ENV > Nacos.Profile > 本地 RestConf.Mode > 默认 prod 的 Fail-Closed 顺序解析运行环境等级。
func (c Config) EffectiveProfile() (string, error) {
	if rawEnv, ok := os.LookupEnv(pkgconfig.EnvAppEnv); ok && strings.TrimSpace(rawEnv) != "" {
		return pkgconfig.ParseProfile(rawEnv)
	}
	if rawNacos := strings.TrimSpace(c.Nacos.Profile); rawNacos != "" {
		return pkgconfig.ParseProfile(rawNacos)
	}
	switch strings.ToLower(strings.TrimSpace(c.Mode)) {
	case pkgconfig.ProfileDev:
		return pkgconfig.ProfileDev, nil
	case pkgconfig.ProfileTest:
		return pkgconfig.ProfileTest, nil
	case "", "pro", "rt", "pre", pkgconfig.ProfileProd:
		return pkgconfig.ProfileProd, nil
	default:
		return pkgconfig.ProfileProd, nil
	}
}

// Validate 校验资源服务安全配置（非 dev 环境要求显式配置 CryptoMasterKey 或 BLADE_CRYPTO_MASTER_KEY）。
func (c Config) Validate() error {
	profile, err := c.EffectiveProfile()
	if err != nil {
		return err
	}
	if profile != pkgconfig.ProfileDev && c.ResolveCryptoMasterKey() == "" && !crypto.IsInitialized() {
		return fmt.Errorf("非 dev 环境 (%s) 启动 resource 服务必须配置 CryptoMasterKey 或 %s", profile, crypto.EnvMasterKey)
	}
	return nil
}
