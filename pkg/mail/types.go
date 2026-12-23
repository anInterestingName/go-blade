// Package mail 提供通用事务性邮件传输驱动、SSRF 拨号护栏、头部防注入及多格式模板渲染引擎。
package mail

import (
	"crypto/tls"
	"errors"
	"fmt"
	netmail "net/mail"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-blade/pkg/xerr"
)

const (
	// ProviderSMTP 表示基于 STARTTLS 或隐式 TLS 的标准 SMTP 驱动。
	ProviderSMTP = "SMTP"
	// ProviderResendAPI 表示基于 HTTPS 443 的 Resend REST API 驱动。
	ProviderResendAPI = "RESEND_API"

	// SecuritySTARTTLS 表示 SMTP STARTTLS 加密传输（默认端口 587）。
	SecuritySTARTTLS = "STARTTLS"
	// SecurityImplicitTLS 表示 SMTP 隐式 TLS 加密传输（默认端口 465 / 2465）。
	SecurityImplicitTLS = "IMPLICIT_TLS"
	// SecurityHTTPS 表示基于 HTTPS 443 的 API 传输。
	SecurityHTTPS = "HTTPS"

	// ChannelModeInheritPlatform 表示租户继承平台默认通道策略。
	ChannelModeInheritPlatform = "INHERIT_PLATFORM"
	// ChannelModeCustom 表示租户使用自定义活跃通道（未启用时严格 Fail-Closed）。
	ChannelModeCustom = "CUSTOM"
	// ChannelModeDisabled 表示停用当前租户的邮件发信能力。
	ChannelModeDisabled = "DISABLED"

	// SourceCustom 表示由当前租户自定义活跃通道生效。
	SourceCustom = "CUSTOM"
	// SourceInheritPlatform 表示继承平台管理租户有效通道。
	SourceInheritPlatform = "INHERIT_PLATFORM"
	// SourceEnvFallback 表示由部署环境变量 SMTP_* 只读兜底生效。
	SourceEnvFallback = "ENV_FALLBACK"
	// SourceDisabled 表示当前租户策略显式停用发信。
	SourceDisabled = "DISABLED"
	// SourceUnconfigured 表示当前无任何可用发信通道。
	SourceUnconfigured = "UNCONFIGURED"

	// FormatHTML 表示发送 multipart/alternative（text/plain + text/html）邮件。
	FormatHTML = "HTML"
	// FormatTEXT 表示仅发送 text/plain 纯文本邮件。
	FormatTEXT = "TEXT"

	// EditModeStructured 表示使用结构化文案与系统 600px 响应式品牌母版。
	EditModeStructured = "STRUCTURED"
	// EditModeCustomHTML 表示使用受控白名单清洗后的自定义 HTML 源码。
	EditModeCustomHTML = "CUSTOM_HTML"

	// LocaleZHCN 表示简体中文模板语言。
	LocaleZHCN = "zh-CN"
	// LocaleENUS 表示英文模板语言。
	LocaleENUS = "en-US"

	// StageCredential 表示四段诊断第 1 步：凭据就绪与解密校验。
	StageCredential = "CREDENTIAL"
	// StageNetworkTLS 表示四段诊断第 2 步：SSRF 校验与 TCP/TLS 握手。
	StageNetworkTLS = "NETWORK_TLS"
	// StageAuth 表示四段诊断第 3 步：邮局账号或 API Key 认证。
	StageAuth = "AUTH"
	// StageTestDelivery 表示四段诊断第 4 步：真实测试邮件投递。
	StageTestDelivery = "TEST_DELIVERY"

	// StepPassed 表示诊断步骤通过。
	StepPassed = "PASSED"
	// StepFailed 表示诊断步骤失败。
	StepFailed = "FAILED"
	// StepSkipped 表示诊断步骤跳过。
	StepSkipped = "SKIPPED"

	// SendStatusSent 表示投递成功。
	SendStatusSent = "SENT"
	// SendStatusFailed 表示投递失败。
	SendStatusFailed = "FAILED"

	// ErrStageConfig 表示通道参数校验阶段失败。
	ErrStageConfig = "CONFIG"
	// ErrStageSSRF 表示 SSRF 安全策略拦截阶段失败。
	ErrStageSSRF = "SSRF"
	// ErrStageTCPConnect 表示底层 TCP 建连阶段失败。
	ErrStageTCPConnect = "TCP_CONNECT"
	// ErrStageTLS 表示 TLS 握手或证书校验阶段失败。
	ErrStageTLS = "TLS"
	// ErrStageAuth 表示邮局身份认证阶段失败。
	ErrStageAuth = "AUTH"
	// ErrStageData 表示邮件正文提交阶段失败。
	ErrStageData = "DATA"
	// ErrStageHTTPAPI 表示 HTTP 邮件服务商接口调用阶段失败。
	ErrStageHTTPAPI = "HTTP_API"

	// SceneAuthLoginCode 表示登录验证码场景。
	SceneAuthLoginCode = "auth.login_code"
	// SceneAuthRegisterCode 表示注册验证码场景。
	SceneAuthRegisterCode = "auth.register_code"
	// SceneAuthBindEmailCode 表示绑定或改绑邮箱验证码场景。
	SceneAuthBindEmailCode = "auth.bind_email_code"
	// SceneAuthResetPasswordCode 表示密码重置验证码场景。
	SceneAuthResetPasswordCode = "auth.reset_password_code"
	// SceneSystemTestMail 表示系统诊断测试邮件场景。
	SceneSystemTestMail = "system.test_mail"
	// SceneNotificationAlert 表示统一通知中台单条业务提醒邮件场景。
	SceneNotificationAlert = "notification.alert"
	// SceneNotificationDigest 表示统一通知中台批量摘要聚合邮件场景。
	SceneNotificationDigest = "notification.digest"

	// CredentialMaskPlaceholder 表示编辑通道时保留已有密文的占位掩码。
	CredentialMaskPlaceholder = "******"

	// DefaultDeliveryTimeout 限制单次邮件投递的总超时时间。
	DefaultDeliveryTimeout = 60 * time.Second
	// DefaultDialTimeout 限制单次 TCP 建连超时时间。
	DefaultDialTimeout = 5 * time.Second
	// DefaultIOTimeout 限制单次 SMTP/HTTP 读写操作超时时间。
	DefaultIOTimeout = 30 * time.Second
	// DefaultResendOrigin 为 Resend HTTP API 默认接入地址。
	DefaultResendOrigin = "https://api.resend.com"
)

var hexColorPattern = regexp.MustCompile(`^#[0-9A-Fa-f]{6}$`)

// ChannelConfig 描述单次发信或诊断所需的通道配置与明文凭据（明文仅驻留调用期内存）。
type ChannelConfig struct {
	Provider     string
	Preset       string
	Host         string
	Port         int
	SecurityMode string
	Username     string
	Secret       string
	FromAddress  string
	FromName     string
	ReplyTo      string
}

// DialOptions 控制 SSRF 网络边界、超时预算与测试注入。
type DialOptions struct {
	// AllowLocalDebugHost 仅在 dev 环境显式开启时允许连接本机回环调试邮局，绝不放行云元数据地址。
	AllowLocalDebugHost bool
	// Lookup 可选 DNS 解析注入函数，为空时使用系统默认解析器。
	Lookup LookupNetIPFunc
	// DialTimeout 覆盖默认 TCP 建连超时。
	DialTimeout time.Duration
	// IOTimeout 覆盖默认单次网络读写超时。
	IOTimeout time.Duration
	// TLSConfig 可选 TLS 配置模板（仅用于测试注入本地 CA；生产留空时强制 TLS >= 1.2 且校验服务端证书）。
	TLSConfig *tls.Config
}

// Message 表示渲染完成后待投递的邮件载荷。
type Message struct {
	To       string
	Subject  string
	Format   string
	HTMLBody string
	TextBody string
}

// SendResult 表示上游邮局成功受理后的回执结果。
type SendResult struct {
	Provider          string
	ProviderMessageID string
	LatencyMs         int32
}

// DiagnosticStep 表示四段连通性诊断中单个阶段的脱敏结果。
type DiagnosticStep struct {
	Stage      string
	Status     string
	ErrorCode  string
	Message    string
	Suggestion string
	LatencyMs  int32
}

// DeliveryError 表示已脱敏的结构化邮件投递错误（绝不回显凭据明文）。
type DeliveryError struct {
	Stage      string
	ErrorCode  string
	Message    string
	Suggestion string
	BizCode    int
	Cause      error
}

// Error 返回安全的中文/规范化错误摘要。
func (e *DeliveryError) Error() string {
	if e == nil {
		return ""
	}
	if e.ErrorCode != "" && !strings.Contains(e.Message, e.ErrorCode) {
		return fmt.Sprintf("%s (%s)", e.Message, e.ErrorCode)
	}
	return e.Message
}

// Unwrap 暴露底层原因供 errors.Is / errors.As 判断。
func (e *DeliveryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ToCodeError 将投递错误转换为统一的 *xerr.CodeError。
func (e *DeliveryError) ToCodeError() *xerr.CodeError {
	if e == nil {
		return nil
	}
	code := e.BizCode
	if code == 0 {
		code = xerr.MailDeliveryFailed
	}
	msg := strings.TrimSpace(e.Message)
	if msg == "" {
		msg = xerr.MapErrMsg(code)
	}
	return xerr.NewCodeError(code, msg)
}

// BrandProfile 表示租户全局邮件品牌外观配置。
type BrandProfile struct {
	BrandName       string
	LogoURL         string
	PrimaryColor    string
	DefaultFromName string
	FooterText      string
	SupportEmail    string
	SupportURL      string
}

// DefaultBrandProfile 返回系统内置默认品牌外观。
func DefaultBrandProfile() BrandProfile {
	return BrandProfile{
		BrandName:    "Blade",
		PrimaryColor: "#1677FF",
	}
}

// StructuredTemplate 表示结构化邮件编辑模式的可视化字段。
type StructuredTemplate struct {
	Heading        string `json:"heading"`
	Intro          string `json:"intro"`
	HighlightLabel string `json:"highlight_label"`
	BodyNote       string `json:"body_note"`
	SecurityNotice string `json:"security_notice"`
}

// TemplateSpec 表示待校验或待渲染的邮件场景模板定义。
type TemplateSpec struct {
	SceneCode  string
	Locale     string
	Format     string
	EditMode   string
	Subject    string
	Structured StructuredTemplate
	CustomHTML string
	CustomText string
}

// RenderedMail 表示模板渲染与清洗后的最终邮件内容。
type RenderedMail struct {
	Subject  string
	HTMLBody string
	TextBody string
	Format   string
}

// VariableSpec 描述单个场景白名单变量的元信息。
type VariableSpec struct {
	Name      string
	LabelZH   string
	LabelEN   string
	Required  bool
	ExampleZH string
	ExampleEN string
}

// SceneSpec 描述单个内置业务邮件场景的元信息与变量契约。
type SceneSpec struct {
	Code          string
	NameZH        string
	NameEN        string
	Ephemeral     bool
	SafeSubjectZH string
	SafeSubjectEN string
	Variables     []VariableSpec
}

// NormalizeLocale 将任意语言标记规范化为支持的模板语言（zh-CN 或 en-US）。
func NormalizeLocale(raw string) string {
	v := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(raw, "_", "-")))
	if v == "en" || strings.HasPrefix(v, "en-") {
		return LocaleENUS
	}
	return LocaleZHCN
}

// IsSupportedLocale 判断字符串是否为精确支持的模板语言标识。
func IsSupportedLocale(locale string) bool {
	return locale == LocaleZHCN || locale == LocaleENUS
}

// ValidateHeaderValue 校验邮件头相关字段，严禁出现 \r、\n、\x00 或任意 ASCII 控制字符。
func ValidateHeaderValue(field, value string) error {
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return xerr.NewCodeError(xerr.MailHeaderInjection, fmt.Sprintf("邮件头字段 %s 包含非法换行或控制字符", field))
		}
	}
	return nil
}

// ValidateEmailAddress 校验单个合法邮箱地址并拦截头部注入字符。
func ValidateEmailAddress(raw string) (string, error) {
	if err := ValidateHeaderValue("email", raw); err != nil {
		return "", err
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 254 {
		return "", xerr.NewCodeError(xerr.RequestParamError, "邮箱地址格式无效")
	}
	parsed, err := netmail.ParseAddress(trimmed)
	if err != nil || parsed.Address != trimmed || !strings.Contains(trimmed, "@") {
		return "", xerr.NewCodeError(xerr.RequestParamError, "邮箱地址格式无效")
	}
	return trimmed, nil
}

// ValidateHTTPSURL 校验可选 HTTPS 链接（允许空串，非空必须为无控制字符的合法 https:// URL）。
func ValidateHTTPSURL(field, raw string) error {
	if err := ValidateHeaderValue(field, raw); err != nil {
		return err
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	u, err := url.Parse(trimmed)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || strings.TrimSpace(u.Hostname()) == "" {
		return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s 必须为有效的 https:// 链接", field))
	}
	return nil
}

// ValidateBrandProfile 校验品牌外观字段的安全性与格式合法性。
func ValidateBrandProfile(p BrandProfile) error {
	name := strings.TrimSpace(p.BrandName)
	if name == "" || utf8.RuneCountInString(name) > 80 {
		return xerr.NewCodeError(xerr.RequestParamError, "品牌名称不能为空且不超过 80 字符")
	}
	if err := ValidateHeaderValue("brand_name", p.BrandName); err != nil {
		return err
	}
	if err := ValidateHeaderValue("default_from_name", p.DefaultFromName); err != nil {
		return err
	}
	if utf8.RuneCountInString(strings.TrimSpace(p.DefaultFromName)) > 100 {
		return xerr.NewCodeError(xerr.RequestParamError, "默认发件人显示名不能超过 100 字符")
	}
	if err := ValidateHTTPSURL("logo_url", p.LogoURL); err != nil {
		return err
	}
	if err := ValidateHTTPSURL("support_url", p.SupportURL); err != nil {
		return err
	}
	color := strings.TrimSpace(p.PrimaryColor)
	if !hexColorPattern.MatchString(color) {
		return xerr.NewCodeError(xerr.RequestParamError, "品牌主题色必须为合法的 #RRGGBB 格式")
	}
	if strings.TrimSpace(p.SupportEmail) != "" {
		if _, err := ValidateEmailAddress(p.SupportEmail); err != nil {
			return err
		}
	}
	if utf8.RuneCountInString(p.FooterText) > 500 {
		return xerr.NewCodeError(xerr.RequestParamError, "页脚说明不能超过 500 字符")
	}
	return nil
}

// ValidateChannelConfig 校验通道配置参数、安全传输模式与头部字段（不执行网络请求）。
func ValidateChannelConfig(cfg ChannelConfig, requireSecret bool) error {
	if err := ValidateHeaderValue("host", cfg.Host); err != nil {
		return err
	}
	if err := ValidateHeaderValue("username", cfg.Username); err != nil {
		return err
	}
	if err := ValidateHeaderValue("from_address", cfg.FromAddress); err != nil {
		return err
	}
	if err := ValidateHeaderValue("from_name", cfg.FromName); err != nil {
		return err
	}
	if err := ValidateHeaderValue("reply_to", cfg.ReplyTo); err != nil {
		return err
	}
	if _, err := ValidateEmailAddress(cfg.FromAddress); err != nil {
		return err
	}
	if strings.TrimSpace(cfg.ReplyTo) != "" {
		if _, err := ValidateEmailAddress(cfg.ReplyTo); err != nil {
			return err
		}
	}
	if requireSecret && (strings.TrimSpace(cfg.Secret) == "" || cfg.Secret == CredentialMaskPlaceholder) {
		return xerr.NewCode(xerr.MailCredentialRequired)
	}

	switch cfg.Provider {
	case ProviderSMTP:
		host := strings.TrimSpace(cfg.Host)
		if host == "" || strings.ContainsAny(host, " /\\") {
			return xerr.NewCodeError(xerr.RequestParamError, "SMTP 服务器地址无效")
		}
		if cfg.SecurityMode != SecuritySTARTTLS && cfg.SecurityMode != SecurityImplicitTLS {
			return xerr.NewCodeError(xerr.RequestParamError, "SMTP 仅支持 STARTTLS 或 IMPLICIT_TLS 加密传输，禁止明文连接")
		}
		if cfg.Port < 0 || cfg.Port > 65535 {
			return xerr.NewCodeError(xerr.RequestParamError, "SMTP 端口号无效")
		}
		if strings.TrimSpace(cfg.Username) == "" {
			return xerr.NewCodeError(xerr.RequestParamError, "SMTP 登录账号不能为空")
		}
	case ProviderResendAPI:
		if cfg.SecurityMode != "" && cfg.SecurityMode != SecurityHTTPS {
			return xerr.NewCodeError(xerr.RequestParamError, "RESEND_API 仅支持 HTTPS 传输模式")
		}
		origin := strings.TrimSpace(cfg.Host)
		if origin == "" {
			origin = DefaultResendOrigin
		}
		u, err := url.Parse(origin)
		if err != nil || !strings.EqualFold(u.Scheme, "https") || strings.TrimSpace(u.Hostname()) == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return xerr.NewCodeError(xerr.RequestParamError, "RESEND_API 端点必须为合法的 https:// Origin")
		}
		if cfg.Port != 0 && cfg.Port != 443 {
			return xerr.NewCodeError(xerr.RequestParamError, "RESEND_API 端口必须为 443")
		}
	default:
		return xerr.NewCodeError(xerr.RequestParamError, "不支持的邮件驱动类型")
	}
	return nil
}

// MaskEmail 将邮箱地址脱敏为 a***e@example.com 形式，适用于日志与界面回显。
func MaskEmail(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	at := strings.LastIndexByte(trimmed, '@')
	if at <= 0 || at >= len(trimmed)-1 {
		runes := []rune(trimmed)
		if len(runes) <= 2 {
			return "***"
		}
		return string(runes[0]) + "***" + string(runes[len(runes)-1])
	}
	local := []rune(trimmed[:at])
	domain := trimmed[at+1:]
	if len(local) == 1 {
		return string(local[0]) + "***@" + domain
	}
	return string(local[0]) + "***" + string(local[len(local)-1]) + "@" + domain
}

// ClearBytes 擦除敏感字节切片内容，降低凭据在内存中的滞留时间。
func ClearBytes(b []byte) {
	clear(b)
}

func effectiveDialTimeout(opts DialOptions) time.Duration {
	if opts.DialTimeout > 0 {
		return opts.DialTimeout
	}
	return DefaultDialTimeout
}

func effectiveIOTimeout(opts DialOptions) time.Duration {
	if opts.IOTimeout > 0 {
		return opts.IOTimeout
	}
	return DefaultIOTimeout
}

// AsDeliveryError 从错误链中提取结构化 DeliveryError。
func AsDeliveryError(err error) (*DeliveryError, bool) {
	var de *DeliveryError
	if errors.As(err, &de) {
		return de, true
	}
	return nil, false
}
