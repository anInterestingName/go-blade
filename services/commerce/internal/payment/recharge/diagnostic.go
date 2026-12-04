// Package recharge 提供收款通道只读连通性诊断能力，严守零资金副作用与凭据脱敏红线。
package recharge

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"gorm.io/gorm"
)

const (
	diagnosticCheckCredential = "CREDENTIAL"
	diagnosticCheckGateway    = "GATEWAY"
	diagnosticCheckWebhook    = "WEBHOOK"
	diagnosticCheckProtocol   = "PROTOCOL"

	diagnosticGatewayTimeout  = 4 * time.Second
	diagnosticProtocolTimeout = 6 * time.Second
)

// DiagnoseMerchant 对当前经营租户下的指定收款商户执行只读四段连通性诊断。
// 诊断全过程不写入任何订单表、不发起真实下单，并在退出前清理内存中的已解密凭据。
func (s Service) DiagnoseMerchant(ctx context.Context, rawMerchantID string) (*v1.PaymentMerchantDiagnostic, error) {
	return s.diagnoseMerchant(ctx, rawMerchantID, channel.ProbeGatewayTLS)
}

func (s Service) diagnoseMerchant(
	ctx context.Context,
	rawMerchantID string,
	probeGateway func(context.Context, string) error,
) (*v1.PaymentMerchantDiagnostic, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	merchantID, err := domain.ID(rawMerchantID)
	if err != nil {
		return nil, err
	}
	merchant, err := s.Configuration.InspectMerchant(ctx, session, merchantID)
	if err != nil {
		return nil, err
	}
	if probeGateway == nil {
		probeGateway = channel.ProbeGatewayTLS
	}

	var route configuration.Route
	defer func() {
		clear(route.Fields)
	}()

	// 1. CREDENTIAL：检查密钥环就绪、凭据存在性、解密完整性及渠道格式校验。
	credCheck := &v1.DiagnosticCheck{Code: diagnosticCheckCredential}
	if s.Configuration.Keys == nil {
		credCheck.Detail = "支付凭据加密密钥环未就绪，请先配置服务端密钥环"
	} else {
		loaded, credErr := s.Configuration.ReadMerchantCredential(ctx, session, merchantID, 0)
		route = loaded
		switch {
		case credErr == nil:
			credCheck.Ok = true
			credCheck.Detail = fmt.Sprintf("已配置加密凭据（v%d），格式校验通过", route.CredentialVersion)
		case errors.Is(credErr, gorm.ErrRecordNotFound):
			credCheck.Detail = "尚未配置商户凭据"
		default:
			var ce *xerr.CodeError
			if errors.As(credErr, &ce) && ce.Code == xerr.SettingsUnavailable {
				credCheck.Detail = "商户凭据解密或格式校验失败，请重新轮换凭据"
			} else {
				return nil, credErr
			}
		}
	}

	// 2. GATEWAY：解析官方/易支付规范化 HTTPS 端点并执行公网 443 SSRF 隔离 TLS 握手探针。
	gatewayCheck := &v1.DiagnosticCheck{Code: diagnosticCheckGateway}
	endpoint, epErr := channel.GatewayEndpoint(merchant.Channel, merchant.GatewayURL)
	if epErr != nil {
		gatewayCheck.Detail = "网关地址不符合安全规范（仅允许公网 HTTPS 标准 443 端口域名）"
	} else {
		host := diagnosticEndpointHost(endpoint)
		gwCtx, gwCancel := context.WithTimeout(ctx, diagnosticGatewayTimeout)
		probeErr := probeGateway(gwCtx, endpoint)
		gwCancel()
		switch {
		case probeErr == nil:
			gatewayCheck.Ok = true
			gatewayCheck.Detail = fmt.Sprintf("网关 %s 公网 443 TLS 握手正常", host)
		case errors.Is(probeErr, channel.ErrRequest):
			gatewayCheck.Detail = "网关目标被 SSRF 安全策略拦截（仅允许解析为公网 IP 的 HTTPS 443 域名）"
		case isDiagnosticTimeout(probeErr) || errors.Is(gwCtx.Err(), context.DeadlineExceeded):
			gatewayCheck.Detail = fmt.Sprintf("网关 %s 公网 443 TLS 握手超时，请检查出站网络连通性", host)
		case errors.Is(ctx.Err(), context.Canceled):
			return nil, ctx.Err()
		default:
			gatewayCheck.Detail = fmt.Sprintf("网关 %s 公网 443 DNS 解析或 TLS 握手失败，请检查网络或证书配置", host)
		}
	}

	// 3. WEBHOOK：检查商户自定义异步通知地址或租户公网回调域名是否就绪，并输出实际通知地址。
	addresses, err := s.Configuration.Addresses(ctx, session)
	if err != nil {
		return nil, err
	}
	webhookCheck := &v1.DiagnosticCheck{Code: diagnosticCheckWebhook}
	notifyURL := configuration.ResolveMerchantNotifyURL(addresses.GetNotifyOrigin(), merchant.NotifyURL, merchant.Channel, merchant.ID.String())
	switch {
	case notifyURL == "":
		webhookCheck.Detail = "尚未配置商户异步通知地址，也未配置公网回调域名（notify_origin），渠道将无法送达支付异步通知"
	case strings.TrimSpace(merchant.NotifyURL) != "":
		webhookCheck.Ok = true
		webhookCheck.Detail = fmt.Sprintf("已配置商户专属异步通知地址：%s", notifyURL)
	default:
		webhookCheck.Ok = true
		webhookCheck.Detail = fmt.Sprintf("公网回调域名已就绪，专属通知地址：%s", notifyURL)
	}

	// 4. PROTOCOL：当凭据与网关连通均通过时，执行只读查单探针验证加签、传输与响应验签全链路。
	protocolCheck := &v1.DiagnosticCheck{Code: diagnosticCheckProtocol}
	var latencyMS int64
	switch {
	case !credCheck.Ok:
		protocolCheck.Detail = "凭据检查未通过，已跳过协议查单探针"
	case !gatewayCheck.Ok:
		protocolCheck.Detail = "网关连通检查未通过，已跳过协议查单探针"
	default:
		adapter, adapterErr := s.adapter(route)
		if adapterErr != nil {
			if errors.Is(adapterErr, channel.ErrCredentials) {
				protocolCheck.Detail = "渠道认证失败，请核对商户号、应用标识及私钥/密钥"
			} else {
				protocolCheck.Detail = "无法初始化渠道适配器，请核对商户凭据与渠道配置"
			}
		} else {
			probeOrderNo := "PROBE" + snowflake.NextID().String()
			probeCtx, probeCancel := context.WithTimeout(ctx, diagnosticProtocolTimeout)
			start := time.Now()
			payment, queryErr := adapter.QueryPayment(probeCtx, probeOrderNo)
			latencyMS = max(int64(0), time.Since(start).Milliseconds())
			probeErr := probeCtx.Err()
			probeCancel()

			switch {
			case queryErr == nil && payment.State == channel.PaymentNotFound:
				protocolCheck.Ok = true
				protocolCheck.Detail = "只读查单探针握手成功（渠道确认探针单不存在，加签/传输/响应验签全通）"
			case queryErr == nil:
				protocolCheck.Detail = "探针查单返回非预期状态，请核对网关配置"
			case errors.Is(queryErr, channel.ErrSignature):
				protocolCheck.Detail = "渠道响应验签失败或公钥/API 密钥不匹配"
			case errors.Is(queryErr, channel.ErrCredentials):
				protocolCheck.Detail = "渠道认证失败，请核对商户号、应用标识及私钥/密钥"
			case errors.Is(queryErr, channel.ErrMismatch):
				protocolCheck.Detail = "渠道返回商户身份与当前配置不一致"
			case isDiagnosticTimeout(queryErr) || errors.Is(probeErr, context.DeadlineExceeded):
				protocolCheck.Detail = "渠道网关请求超时，请检查网络连通性"
			case errors.Is(ctx.Err(), context.Canceled):
				return nil, ctx.Err()
			default:
				protocolCheck.Detail = "渠道查单调用失败（上游拒绝、签名错误或服务异常），请核对商户配置与网关状态"
			}
		}
	}

	return &v1.PaymentMerchantDiagnostic{
		MerchantId: merchant.ID.String(),
		Channel:    merchant.Channel,
		Healthy:    credCheck.Ok && gatewayCheck.Ok && webhookCheck.Ok && protocolCheck.Ok,
		LatencyMs:  latencyMS,
		Checks:     []*v1.DiagnosticCheck{credCheck, gatewayCheck, webhookCheck, protocolCheck},
	}, nil
}

func diagnosticEndpointHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return raw
	}
	return strings.ToLower(u.Hostname())
}

func isDiagnosticTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
