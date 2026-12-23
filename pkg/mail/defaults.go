package mail

import (
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-blade/pkg/xerr"
)

var authCodeVariables = []VariableSpec{
	{
		Name:      "code",
		LabelZH:   "一次性验证码",
		LabelEN:   "One-time verification code",
		Required:  true,
		ExampleZH: "482916",
		ExampleEN: "482916",
	},
	{
		Name:      "expiresMinutes",
		LabelZH:   "有效分钟数",
		LabelEN:   "Expiration minutes",
		Required:  false,
		ExampleZH: "5",
		ExampleEN: "5",
	},
	{
		Name:      "brandName",
		LabelZH:   "品牌名称",
		LabelEN:   "Brand name",
		Required:  false,
		ExampleZH: "Blade",
		ExampleEN: "Blade",
	},
	{
		Name:      "email",
		LabelZH:   "收件人邮箱",
		LabelEN:   "Recipient email",
		Required:  false,
		ExampleZH: "user@example.com",
		ExampleEN: "user@example.com",
	},
	{
		Name:      "supportEmail",
		LabelZH:   "客服联系邮箱",
		LabelEN:   "Support email",
		Required:  false,
		ExampleZH: "support@example.com",
		ExampleEN: "support@example.com",
	},
}

var testMailVariables = []VariableSpec{
	{
		Name:      "brandName",
		LabelZH:   "品牌名称",
		LabelEN:   "Brand name",
		Required:  false,
		ExampleZH: "Blade",
		ExampleEN: "Blade",
	},
	{
		Name:      "channelName",
		LabelZH:   "测试通道名称",
		LabelEN:   "Mail channel name",
		Required:  false,
		ExampleZH: "默认发信通道",
		ExampleEN: "Default Mail Channel",
	},
	{
		Name:      "sentAt",
		LabelZH:   "发送时间",
		LabelEN:   "Sent timestamp",
		Required:  false,
		ExampleZH: "2026-12-06 09:30:00",
		ExampleEN: "2026-12-06 09:30:00 UTC",
	},
	{
		Name:      "operatorName",
		LabelZH:   "触发操作人",
		LabelEN:   "Operator name",
		Required:  false,
		ExampleZH: "管理员",
		ExampleEN: "Administrator",
	},
}

var notificationAlertVariables = []VariableSpec{
	{
		Name:      "title",
		LabelZH:   "通知标题",
		LabelEN:   "Notification title",
		Required:  true,
		ExampleZH: "新的充值退款申请待审核",
		ExampleEN: "New refund request pending review",
	},
	{
		Name:      "summary",
		LabelZH:   "通知摘要",
		LabelEN:   "Notification summary",
		Required:  true,
		ExampleZH: "您有一条待处理的业务通知，请及时登录系统查看。",
		ExampleEN: "You have a business notification awaiting your attention.",
	},
	{
		Name:      "actionUrl",
		LabelZH:   "跳转链接",
		LabelEN:   "Action URL",
		Required:  false,
		ExampleZH: "https://app.example.com/commerce/orders",
		ExampleEN: "https://app.example.com/commerce/orders",
	},
	{
		Name:      "occurredAt",
		LabelZH:   "发生时间",
		LabelEN:   "Occurred at",
		Required:  false,
		ExampleZH: "2026-12-23 10:00:00 UTC",
		ExampleEN: "2026-12-23 10:00:00 UTC",
	},
	{
		Name:      "brandName",
		LabelZH:   "品牌名称",
		LabelEN:   "Brand name",
		Required:  false,
		ExampleZH: "Blade",
		ExampleEN: "Blade",
	},
}

var notificationDigestVariables = []VariableSpec{
	{
		Name:      "title",
		LabelZH:   "摘要标题",
		LabelEN:   "Digest title",
		Required:  true,
		ExampleZH: "通知消息汇总",
		ExampleEN: "Notification digest",
	},
	{
		Name:      "summary",
		LabelZH:   "摘要内容",
		LabelEN:   "Digest summary",
		Required:  true,
		ExampleZH: "过去一段时间共收到 5 条通知，请登录站内通知中心查看明细。",
		ExampleEN: "You received 5 notifications in the recent window. Sign in to view details.",
	},
	{
		Name:      "itemCount",
		LabelZH:   "汇总条数",
		LabelEN:   "Item count",
		Required:  false,
		ExampleZH: "5",
		ExampleEN: "5",
	},
	{
		Name:      "windowLabel",
		LabelZH:   "时间窗口",
		LabelEN:   "Time window",
		Required:  false,
		ExampleZH: "最近 5 分钟",
		ExampleEN: "Last 5 minutes",
	},
	{
		Name:      "actionUrl",
		LabelZH:   "查看链接",
		LabelEN:   "View URL",
		Required:  false,
		ExampleZH: "https://app.example.com/desk/notice",
		ExampleEN: "https://app.example.com/desk/notice",
	},
	{
		Name:      "brandName",
		LabelZH:   "品牌名称",
		LabelEN:   "Brand name",
		Required:  false,
		ExampleZH: "Blade",
		ExampleEN: "Blade",
	},
}

var builtinScenes = []SceneSpec{
	{
		Code:          SceneAuthLoginCode,
		NameZH:        "登录验证码",
		NameEN:        "Sign-in Verification Code",
		Ephemeral:     true,
		SafeSubjectZH: "登录验证码通知",
		SafeSubjectEN: "Sign-in verification code",
		Variables:     authCodeVariables,
	},
	{
		Code:          SceneAuthRegisterCode,
		NameZH:        "注册验证码",
		NameEN:        "Registration Verification Code",
		Ephemeral:     true,
		SafeSubjectZH: "注册验证码通知",
		SafeSubjectEN: "Registration verification code",
		Variables:     authCodeVariables,
	},
	{
		Code:          SceneAuthBindEmailCode,
		NameZH:        "绑定/改绑邮箱验证码",
		NameEN:        "Email Binding Verification Code",
		Ephemeral:     true,
		SafeSubjectZH: "邮箱绑定验证码通知",
		SafeSubjectEN: "Email binding verification code",
		Variables:     authCodeVariables,
	},
	{
		Code:          SceneAuthResetPasswordCode,
		NameZH:        "密码重置验证码",
		NameEN:        "Password Reset Verification Code",
		Ephemeral:     true,
		SafeSubjectZH: "密码重置验证码通知",
		SafeSubjectEN: "Password reset verification code",
		Variables:     authCodeVariables,
	},
	{
		Code:          SceneSystemTestMail,
		NameZH:        "系统诊断测试邮件",
		NameEN:        "System Diagnostic Test Email",
		Ephemeral:     false,
		SafeSubjectZH: "系统邮件通道测试",
		SafeSubjectEN: "System mail channel test",
		Variables:     testMailVariables,
	},
	{
		Code:          SceneNotificationAlert,
		NameZH:        "业务通知提醒",
		NameEN:        "Notification Alert",
		Ephemeral:     false,
		SafeSubjectZH: "业务通知提醒",
		SafeSubjectEN: "Notification alert",
		Variables:     notificationAlertVariables,
	},
	{
		Code:          SceneNotificationDigest,
		NameZH:        "通知摘要汇总",
		NameEN:        "Notification Digest",
		Ephemeral:     false,
		SafeSubjectZH: "通知消息摘要",
		SafeSubjectEN: "Notification digest",
		Variables:     notificationDigestVariables,
	},
}

var builtinDefaultTemplates = map[string]map[string]TemplateSpec{
	SceneAuthLoginCode: {
		LocaleZHCN: {
			SceneCode: SceneAuthLoginCode,
			Locale:    LocaleZHCN,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "【{{brandName}}】登录验证码",
			Structured: StructuredTemplate{
				Heading:        "登录安全验证",
				Intro:          "您正在使用邮箱验证码登录 {{brandName}}，请在页面中输入下方一次性验证码完成身份验证：",
				HighlightLabel: "登录验证码",
				BodyNote:       "本次验证码为 {{code}}，将在 {{expiresMinutes}} 分钟后失效，仅限本人本次登录使用。",
				SecurityNotice: "切勿将验证码透露给任何人。如非本人操作，请忽略此邮件并及时检查账号安全。",
			},
		},
		LocaleENUS: {
			SceneCode: SceneAuthLoginCode,
			Locale:    LocaleENUS,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "[{{brandName}}] Sign-in verification code",
			Structured: StructuredTemplate{
				Heading:        "Verify your sign-in",
				Intro:          "You are signing in to {{brandName}} with email verification. Enter the one-time code below to continue:",
				HighlightLabel: "Verification code",
				BodyNote:       "Your verification code is {{code}}. It expires in {{expiresMinutes}} minutes.",
				SecurityNotice: "Never share this code with anyone. If you did not attempt to sign in, you can safely ignore this email.",
			},
		},
	},
	SceneAuthRegisterCode: {
		LocaleZHCN: {
			SceneCode: SceneAuthRegisterCode,
			Locale:    LocaleZHCN,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "【{{brandName}}】账号注册验证码",
			Structured: StructuredTemplate{
				Heading:        "欢迎注册 {{brandName}}",
				Intro:          "感谢注册 {{brandName}}，请输入下方验证码以验证您的电子邮箱并完成账号创建：",
				HighlightLabel: "注册验证码",
				BodyNote:       "您的注册验证码为 {{code}}，有效期 {{expiresMinutes}} 分钟。",
				SecurityNotice: "请勿向他人泄露此验证码。若您未发起注册，请直接忽略此邮件。",
			},
		},
		LocaleENUS: {
			SceneCode: SceneAuthRegisterCode,
			Locale:    LocaleENUS,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "[{{brandName}}] Registration verification code",
			Structured: StructuredTemplate{
				Heading:        "Welcome to {{brandName}}",
				Intro:          "Complete your {{brandName}} account registration by entering the verification code below:",
				HighlightLabel: "Verification code",
				BodyNote:       "Your registration code is {{code}}. It expires in {{expiresMinutes}} minutes.",
				SecurityNotice: "Do not share this code with anyone. If you did not create an account, please ignore this email.",
			},
		},
	},
	SceneAuthBindEmailCode: {
		LocaleZHCN: {
			SceneCode: SceneAuthBindEmailCode,
			Locale:    LocaleZHCN,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "【{{brandName}}】邮箱绑定验证码",
			Structured: StructuredTemplate{
				Heading:        "确认绑定安全邮箱",
				Intro:          "您正在为 {{brandName}} 账号绑定或更换电子邮箱，请输入下方验证码确认本次操作：",
				HighlightLabel: "安全验证码",
				BodyNote:       "本次邮箱绑定验证码为 {{code}}，请在 {{expiresMinutes}} 分钟内完成验证。",
				SecurityNotice: "请勿转发或泄露验证码。如非本人发起绑定请求，请忽略此邮件并立即修改账号密码。",
			},
		},
		LocaleENUS: {
			SceneCode: SceneAuthBindEmailCode,
			Locale:    LocaleENUS,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "[{{brandName}}] Email binding verification code",
			Structured: StructuredTemplate{
				Heading:        "Confirm your email address",
				Intro:          "You requested to link or update the email address on your {{brandName}} account. Use the code below to confirm:",
				HighlightLabel: "Verification code",
				BodyNote:       "Your confirmation code is {{code}}. It expires in {{expiresMinutes}} minutes.",
				SecurityNotice: "Never share this code. If you did not request this change, ignore this email and review your account security.",
			},
		},
	},
	SceneAuthResetPasswordCode: {
		LocaleZHCN: {
			SceneCode: SceneAuthResetPasswordCode,
			Locale:    LocaleZHCN,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "【{{brandName}}】密码重置验证码",
			Structured: StructuredTemplate{
				Heading:        "重置登录密码验证",
				Intro:          "您正在申请重置 {{brandName}} 账号的登录密码，请输入下方验证码继续操作：",
				HighlightLabel: "密码重置验证码",
				BodyNote:       "您的密码重置验证码为 {{code}}，{{expiresMinutes}} 分钟内有效。",
				SecurityNotice: "切勿将验证码告知他人。如非本人发起密码重置，请忽略此邮件，您的原密码不会被修改。",
			},
		},
		LocaleENUS: {
			SceneCode: SceneAuthResetPasswordCode,
			Locale:    LocaleENUS,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "[{{brandName}}] Password reset verification code",
			Structured: StructuredTemplate{
				Heading:        "Reset your password",
				Intro:          "We received a request to reset the password for your {{brandName}} account. Enter the code below to proceed:",
				HighlightLabel: "Password reset code",
				BodyNote:       "Your password reset code is {{code}}. It expires in {{expiresMinutes}} minutes.",
				SecurityNotice: "Do not share this code with anyone. If you did not request a password reset, ignore this email and your password will remain unchanged.",
			},
		},
	},
	SceneSystemTestMail: {
		LocaleZHCN: {
			SceneCode: SceneSystemTestMail,
			Locale:    LocaleZHCN,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "【{{brandName}}】邮件通道连通性测试",
			Structured: StructuredTemplate{
				Heading:        "邮件通道测试成功",
				Intro:          "这是一封由 {{brandName}} 邮件配置中心发出的系统诊断测试邮件，说明当前通道已可正常投递。",
				HighlightLabel: "诊断信息",
				BodyNote:       "发信通道：{{channelName}} · 触发人：{{operatorName}} · 发送时间：{{sentAt}}",
				SecurityNotice: "本邮件仅用于管理员验证发信通道与模板外观，无需回复。",
			},
		},
		LocaleENUS: {
			SceneCode: SceneSystemTestMail,
			Locale:    LocaleENUS,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "[{{brandName}}] Mail channel connectivity test",
			Structured: StructuredTemplate{
				Heading:        "Mail channel test succeeded",
				Intro:          "This diagnostic test email was sent from the {{brandName}} Mail Configuration Center to verify end-to-end delivery.",
				HighlightLabel: "Diagnostic details",
				BodyNote:       "Channel: {{channelName}} · Operator: {{operatorName}} · Sent at: {{sentAt}}",
				SecurityNotice: "This message is only for verifying mail delivery and branding settings. No reply is needed.",
			},
		},
	},
	SceneNotificationAlert: {
		LocaleZHCN: {
			SceneCode: SceneNotificationAlert,
			Locale:    LocaleZHCN,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "【{{brandName}}】{{title}}",
			Structured: StructuredTemplate{
				Heading:        "{{title}}",
				Intro:          "您收到一条来自 {{brandName}} 的业务通知：",
				HighlightLabel: "通知摘要",
				BodyNote:       "{{summary}} · 发生时间：{{occurredAt}} · 处理入口：{{actionUrl}}",
				SecurityNotice: "如您不想再接收此类非关键通知邮件，可在站内通知中心调整订阅偏好或免打扰时段。",
			},
		},
		LocaleENUS: {
			SceneCode: SceneNotificationAlert,
			Locale:    LocaleENUS,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "[{{brandName}}] {{title}}",
			Structured: StructuredTemplate{
				Heading:        "{{title}}",
				Intro:          "You received a business notification from {{brandName}}:",
				HighlightLabel: "Summary",
				BodyNote:       "{{summary}} · Occurred at: {{occurredAt}} · Link: {{actionUrl}}",
				SecurityNotice: "You can manage non-mandatory email preferences or quiet hours in the notification center.",
			},
		},
	},
	SceneNotificationDigest: {
		LocaleZHCN: {
			SceneCode: SceneNotificationDigest,
			Locale:    LocaleZHCN,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "【{{brandName}}】{{title}}（{{itemCount}} 条）",
			Structured: StructuredTemplate{
				Heading:        "{{title}}",
				Intro:          "以下为 {{brandName}} 在 {{windowLabel}} 内为您聚合的通知摘要（共 {{itemCount}} 条）：",
				HighlightLabel: "摘要详情",
				BodyNote:       "{{summary}} · 查看全部：{{actionUrl}}",
				SecurityNotice: "您可以在站内通知中心随时将邮件接收策略切换为实时或摘要模式。",
			},
		},
		LocaleENUS: {
			SceneCode: SceneNotificationDigest,
			Locale:    LocaleENUS,
			Format:    FormatHTML,
			EditMode:  EditModeStructured,
			Subject:   "[{{brandName}}] {{title}} ({{itemCount}})",
			Structured: StructuredTemplate{
				Heading:        "{{title}}",
				Intro:          "Here is your {{brandName}} notification digest for {{windowLabel}} ({{itemCount}} items):",
				HighlightLabel: "Digest details",
				BodyNote:       "{{summary}} · View all: {{actionUrl}}",
				SecurityNotice: "You can switch between immediate and digest email delivery in the notification center.",
			},
		},
	},
}

// Scenes 返回全部 Phase 1 内置邮件场景契约的深拷贝。
func Scenes() []SceneSpec {
	out := make([]SceneSpec, len(builtinScenes))
	for i, s := range builtinScenes {
		s.Variables = slices.Clone(s.Variables)
		out[i] = s
	}
	return out
}

// LookupScene 按场景编码查询场景元信息与变量白名单。
func LookupScene(sceneCode string) (SceneSpec, bool) {
	for _, s := range builtinScenes {
		if s.Code == sceneCode {
			s.Variables = slices.Clone(s.Variables)
			return s, true
		}
	}
	return SceneSpec{}, false
}

// DefaultTemplate 返回指定场景与语言的内置系统默认模板。
func DefaultTemplate(sceneCode, locale string) (TemplateSpec, error) {
	byLocale, ok := builtinDefaultTemplates[sceneCode]
	if !ok {
		return TemplateSpec{}, xerr.NewCode(xerr.MailTemplateNotFound)
	}
	normLocale := NormalizeLocale(locale)
	tpl, ok := byLocale[normLocale]
	if !ok {
		tpl = byLocale[LocaleZHCN]
	}
	return tpl, nil
}

// DefaultTemplates 返回全部内置场景 × 双语（zh-CN / en-US）的有序默认模板集合。
func DefaultTemplates() []TemplateSpec {
	locales := []string{LocaleZHCN, LocaleENUS}
	out := make([]TemplateSpec, 0, len(builtinScenes)*len(locales))
	for _, scene := range builtinScenes {
		for _, loc := range locales {
			if tpl, ok := builtinDefaultTemplates[scene.Code][loc]; ok {
				out = append(out, tpl)
			}
		}
	}
	return out
}

// SampleVariables 生成指定场景用于沙箱预览或测试发信的安全示例变量映射。
func SampleVariables(sceneCode, locale string, brand BrandProfile) map[string]string {
	normLocale := NormalizeLocale(locale)
	scene, ok := LookupScene(sceneCode)
	if !ok {
		return map[string]string{}
	}
	brandName := strings.TrimSpace(brand.BrandName)
	if brandName == "" {
		brandName = DefaultBrandProfile().BrandName
	}
	out := make(map[string]string, len(scene.Variables))
	for _, v := range scene.Variables {
		val := v.ExampleZH
		if normLocale == LocaleENUS {
			val = v.ExampleEN
		}
		switch v.Name {
		case "brandName":
			val = brandName
		case "supportEmail":
			if strings.TrimSpace(brand.SupportEmail) != "" {
				val = strings.TrimSpace(brand.SupportEmail)
			}
		case "sentAt":
			val = time.Now().UTC().Format("2006-01-02 15:04:05 UTC")
		}
		out[v.Name] = val
	}
	return out
}

// SafeSubjectPreview 生成用于写入 blade_mail_delivery_log 的脱敏主题摘要。
// 当 ephemeral 为 true（如认证验证码场景）时强制返回场景固定安全标题，绝不把验证码或敏感变量写入日志。
func SafeSubjectPreview(sceneCode, locale, renderedSubject string, ephemeral bool) string {
	scene, ok := LookupScene(sceneCode)
	if ephemeral || (ok && scene.Ephemeral) {
		if ok {
			if NormalizeLocale(locale) == LocaleENUS {
				return scene.SafeSubjectEN
			}
			return scene.SafeSubjectZH
		}
		if NormalizeLocale(locale) == LocaleENUS {
			return "Verification email"
		}
		return "验证码安全通知"
	}
	trimmed := strings.TrimSpace(renderedSubject)
	if utf8.RuneCountInString(trimmed) <= 200 {
		return trimmed
	}
	runes := []rune(trimmed)
	return string(runes[:200])
}
