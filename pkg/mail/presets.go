package mail

import "slices"

// ProviderPreset 描述内置主流邮件服务商预设参数，供前后端共用。
type ProviderPreset struct {
	Code         string
	LabelZH      string
	LabelEN      string
	Provider     string
	Host         string
	Port         int
	SecurityMode string
	HintZH       string
	HintEN       string
}

var builtinPresets = []ProviderPreset{
	{
		Code:         "resend",
		LabelZH:      "Resend SMTP",
		LabelEN:      "Resend SMTP",
		Provider:     ProviderSMTP,
		Host:         "smtp.resend.com",
		Port:         587,
		SecurityMode: SecuritySTARTTLS,
		HintZH:       "账号固定填写 resend，凭据填写 Resend API Key，并确保发件域名已完成 SPF/DKIM 验证。",
		HintEN:       "Use 'resend' as the username and your Resend API Key as the secret. Verify SPF/DKIM for the sender domain.",
	},
	{
		Code:         "resend_api",
		LabelZH:      "Resend HTTP API",
		LabelEN:      "Resend HTTP API",
		Provider:     ProviderResendAPI,
		Host:         DefaultResendOrigin,
		Port:         443,
		SecurityMode: SecurityHTTPS,
		HintZH:       "通过 HTTPS 443 直连 Resend API，适用于云主机封禁 25/465/587 端口场景，凭据填写 Resend API Key。",
		HintEN:       "Sends over HTTPS 443 for environments that block SMTP ports. Provide your Resend API Key as the secret.",
	},
	{
		Code:         "qq_exmail",
		LabelZH:      "QQ 企业邮箱",
		LabelEN:      "Tencent Exmail (QQ)",
		Provider:     ProviderSMTP,
		Host:         "smtp.exmail.qq.com",
		Port:         465,
		SecurityMode: SecurityImplicitTLS,
		HintZH:       "请使用企业邮箱客户端专用密码，并确认发件人地址与登录账号一致。",
		HintEN:       "Use a dedicated client/app password and ensure the From address matches the authenticated mailbox.",
	},
	{
		Code:         "aliyun_dm",
		LabelZH:      "阿里云邮件推送 (DirectMail)",
		LabelEN:      "Alibaba Cloud DirectMail",
		Provider:     ProviderSMTP,
		Host:         "smtpdm.aliyun.com",
		Port:         465,
		SecurityMode: SecurityImplicitTLS,
		HintZH:       "使用阿里云 DirectMail 控制台创建的发信地址与 SMTP 密码；海外地域请替换为对应区域 SMTP 域名。",
		HintEN:       "Use the sender address and SMTP password from DirectMail console. Adjust the SMTP host for non-CN regions.",
	},
	{
		Code:         "netease_qiye",
		LabelZH:      "网易企业邮箱",
		LabelEN:      "NetEase Enterprise Mail",
		Provider:     ProviderSMTP,
		Host:         "smtphz.qiye.163.com",
		Port:         465,
		SecurityMode: SecurityImplicitTLS,
		HintZH:       "请使用客户端授权密码并启用 SSL 465；部分账号区域使用 smtphz 或 smtp.qiye.163.com。",
		HintEN:       "Use a client authorization password with implicit TLS on port 465.",
	},
	{
		Code:         "aws_ses",
		LabelZH:      "Amazon SES SMTP",
		LabelEN:      "Amazon SES SMTP",
		Provider:     ProviderSMTP,
		Host:         "email-smtp.us-east-1.amazonaws.com",
		Port:         587,
		SecurityMode: SecuritySTARTTLS,
		HintZH:       "请使用 AWS SES 生成的 SMTP 凭据（非 IAM Secret），并将主机替换为实际区域端点。",
		HintEN:       "Use SES SMTP credentials (not raw IAM keys) and replace the host with your AWS region endpoint.",
	},
	{
		Code:         "custom",
		LabelZH:      "自定义 SMTP",
		LabelEN:      "Custom SMTP",
		Provider:     ProviderSMTP,
		Host:         "",
		Port:         587,
		SecurityMode: SecuritySTARTTLS,
		HintZH:       "支持任意遵循 STARTTLS (587) 或隐式 TLS (465/2465) 且具备可信证书的公网 SMTP 服务。",
		HintEN:       "Supports any public SMTP server using STARTTLS (587) or implicit TLS (465/2465) with a valid certificate.",
	},
}

// Presets 返回全部内置服务商预设的只读副本。
func Presets() []ProviderPreset {
	return slices.Clone(builtinPresets)
}

// LookupPreset 按预设编码查找服务商预设。
func LookupPreset(code string) (ProviderPreset, bool) {
	for _, p := range builtinPresets {
		if p.Code == code {
			return p, true
		}
	}
	return ProviderPreset{}, false
}
