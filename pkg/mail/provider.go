package mail

import (
	"context"
	"crypto/tls"
	"fmt"
	netmail "net/mail"
	"strings"

	"github.com/go-blade/pkg/xerr"
)

// ValidateChannel 在保存通道前执行完整的配置、传输协议与 SSRF 远端地址校验。
func ValidateChannel(ctx context.Context, cfg ChannelConfig, requireSecret bool, opts DialOptions) error {
	if err := ValidateChannelConfig(cfg, requireSecret); err != nil {
		return err
	}
	targetHost := strings.TrimSpace(cfg.Host)
	if cfg.Provider == ProviderResendAPI {
		_, host, _, err := resolveResendOrigin(cfg, opts)
		if err != nil {
			return err
		}
		targetHost = host
	}
	return ValidateRemoteHost(ctx, targetHost, opts)
}

// Provider 抽象可插拔邮件传输驱动（如 SMTP、RESEND_API）。
type Provider interface {
	// Name 返回驱动标识（SMTP / RESEND_API）。
	Name() string
	// Send 使用给定通道配置与防 SSRF 拨号选项投递一封已渲染邮件。
	Send(ctx context.Context, cfg ChannelConfig, msg Message, opts DialOptions) (SendResult, error)
	// Diagnose 执行 NETWORK_TLS、AUTH 与可选 TEST_DELIVERY 连通性诊断。
	// 当 testMsg 为 nil 时仅检测网络、TLS 与认证，并将 TEST_DELIVERY 标记为 SKIPPED。
	Diagnose(ctx context.Context, cfg ChannelConfig, testMsg *Message, opts DialOptions) (SendResult, []DiagnosticStep, error)
}

// NewProvider 根据驱动标识构造对应的邮件传输驱动实例。
func NewProvider(providerName string) (Provider, error) {
	switch strings.TrimSpace(providerName) {
	case ProviderSMTP:
		return &SMTPProvider{}, nil
	case ProviderResendAPI:
		return &ResendProvider{}, nil
	default:
		return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("不支持的邮件驱动类型: %s", providerName))
	}
}

func buildTLSConfig(serverName string, opts DialOptions) *tls.Config {
	var cfg *tls.Config
	if opts.TLSConfig != nil {
		cfg = opts.TLSConfig.Clone()
	} else {
		cfg = &tls.Config{}
	}
	cfg.ServerName = serverName
	if cfg.MinVersion < tls.VersionTLS12 {
		cfg.MinVersion = tls.VersionTLS12
	}
	return cfg
}

func formatFromHeader(fromAddress, fromName string) string {
	addr := strings.TrimSpace(fromAddress)
	name := strings.TrimSpace(fromName)
	if name == "" {
		return addr
	}
	return (&netmail.Address{Name: name, Address: addr}).String()
}
