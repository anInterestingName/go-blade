// Package channel 将渠道协议转换为 Commerce 使用的收款、退款和对账事实。
package channel

import (
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"regexp"
	"strings"
)

var accountID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// IsEpay 判断渠道是否为易支付聚合通道（V1 或 V2）。
func IsEpay(provider string) bool {
	return provider == Epay || provider == EpayV2
}

// SupportsRefundQuery 判断渠道是否支持标准退款查询接口。
func SupportsRefundQuery(provider string) bool {
	switch provider {
	case Alipay, WeChat, Allinpay, EpayV2:
		return true
	default:
		return false
	}
}

// Supports 判断适配器是否提供指定支付方式与终端的交互。
func Supports(provider, method, terminal string) bool {
	switch provider {
	case Alipay:
		return method == Alipay && (terminal == Desktop || terminal == Mobile)
	case WeChat:
		return method == WeChat && terminal == Desktop
	case Allinpay:
		return (method == Alipay || method == WeChat) && terminal == Desktop
	case Epay, EpayV2:
		return (method == Alipay || method == WeChat) && (terminal == Desktop || terminal == Mobile)
	default:
		return false
	}
}

// SupportsMerchant 判断商户是否已启用指定终端的渠道产品。
func SupportsMerchant(provider, method, terminal string, fields map[string]string) bool {
	return Supports(provider, method, terminal) && (provider != Alipay || terminal != Mobile || fields["wap_enabled"] == "true")
}

// ValidateCredentials 校验商户标识和各渠道必需的敏感配置。
func ValidateCredentials(provider, merchantRef, appRef string, fields map[string]string) error {
	if !ValidMerchantIdentity(merchantRef, appRef) {
		return ErrCredentials
	}
	if provider == Epay {
		key := fields["merchant_key"]
		if len(fields) != 1 || len(key) == 0 || len(key) > 256 || strings.TrimSpace(key) != key || strings.ContainsAny(key, "\x00\r\n") {
			return ErrCredentials
		}
		return nil
	}
	keys := map[string]bool{"private_key": true, "public_key": true}
	switch provider {
	case Alipay:
		keys["wap_enabled"] = false
		if value, exists := fields["wap_enabled"]; exists && value != "true" && value != "false" {
			return ErrCredentials
		}
	case WeChat:
		keys["merchant_serial"] = true
		keys["platform_serial"] = true
		keys["api_v3_key"] = true
		if len(fields["api_v3_key"]) != 32 || !accountID.MatchString(fields["merchant_serial"]) || !accountID.MatchString(fields["platform_serial"]) {
			return ErrCredentials
		}
	case Allinpay:
		keys["org_id"] = false
		if val := fields["org_id"]; val != "" && !accountID.MatchString(val) {
			return ErrCredentials
		}
	case EpayV2:
		// 仅允许且必填商户 RSA 私钥（private_key）与平台 RSA 公钥（public_key）。
	default:
		return ErrUnsupported
	}
	for key, required := range keys {
		if required && strings.TrimSpace(fields[key]) == "" {
			return ErrCredentials
		}
	}
	for key := range fields {
		if _, ok := keys[key]; !ok {
			return ErrCredentials
		}
	}
	if key := privateKey(fields["private_key"]); key == nil || key.N.BitLen() < 2048 {
		return ErrCredentials
	}
	if key := publicKey(fields["public_key"]); key == nil || key.N.BitLen() < 2048 {
		return ErrCredentials
	}
	return nil
}

// GoPay 的支付宝和通联构造器会自行加上 PEM 头尾。
func sdkKey(pemText string) string {
	block, _ := pem.Decode([]byte(pemText))
	return base64.StdEncoding.EncodeToString(block.Bytes)
}

// ValidMerchantIdentity 校验用于渠道交易与签名的两个不可变外部标识。
func ValidMerchantIdentity(merchantRef, appRef string) bool {
	return accountID.MatchString(merchantRef) && accountID.MatchString(appRef)
}

func privateKey(pemText string) *rsa.PrivateKey {
	trimmed := strings.TrimSpace(pemText)
	if !strings.HasPrefix(trimmed, "-----BEGIN ") {
		return nil
	}
	p, rest := pem.Decode([]byte(trimmed))
	if p == nil || len(strings.TrimSpace(string(rest))) != 0 {
		return nil
	}
	switch p.Type {
	case "RSA PRIVATE KEY":
		key, _ := x509.ParsePKCS1PrivateKey(p.Bytes)
		return key
	case "PRIVATE KEY":
		k, _ := x509.ParsePKCS8PrivateKey(p.Bytes)
		key, _ := k.(*rsa.PrivateKey)
		return key
	default:
		return nil
	}
}

func publicKey(pemText string) *rsa.PublicKey {
	trimmed := strings.TrimSpace(pemText)
	if !strings.HasPrefix(trimmed, "-----BEGIN PUBLIC KEY-----") {
		return nil
	}
	p, rest := pem.Decode([]byte(trimmed))
	if p == nil || len(strings.TrimSpace(string(rest))) != 0 || p.Type != "PUBLIC KEY" {
		return nil
	}
	k, _ := x509.ParsePKIXPublicKey(p.Bytes)
	key, _ := k.(*rsa.PublicKey)
	return key
}
