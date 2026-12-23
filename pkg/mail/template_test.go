package mail

import (
	"errors"
	"strings"
	"testing"

	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

func TestDefaultsAndStructuredMasterRendering(t *testing.T) {
	scenes := Scenes()
	require.Len(t, scenes, 7)
	templates := DefaultTemplates()
	require.Len(t, templates, 14)

	brand := BrandProfile{
		BrandName:       "Acme Cloud",
		LogoURL:         "https://cdn.example.com/logo.png",
		PrimaryColor:    "#0F766E",
		DefaultFromName: "Acme Security",
		FooterText:      "© 2026 Acme Cloud Inc.",
		SupportEmail:    "support@example.com",
		SupportURL:      "https://help.example.com",
	}
	require.NoError(t, ValidateBrandProfile(brand))

	for _, tpl := range templates {
		missing, unknown, err := ValidateTemplate(tpl)
		require.NoError(t, err, "default template %s/%s must be valid", tpl.SceneCode, tpl.Locale)
		require.Empty(t, missing)
		require.Empty(t, unknown)

		vars := SampleVariables(tpl.SceneCode, tpl.Locale, brand)
		rendered, err := RenderTemplate(tpl, brand, vars)
		require.NoError(t, err)
		require.Equal(t, FormatHTML, rendered.Format)
		require.NotEmpty(t, rendered.Subject)
		require.NotEmpty(t, rendered.HTMLBody)
		require.NotEmpty(t, rendered.TextBody)
		require.NotContains(t, rendered.HTMLBody, "ZgotmplZ")
		require.Contains(t, rendered.HTMLBody, `<html lang="`+tpl.Locale+`">`)
		require.Contains(t, rendered.HTMLBody, "max-width:600px")
		require.Contains(t, rendered.HTMLBody, "#0F766E")
		require.Contains(t, rendered.HTMLBody, "Acme Cloud")
		require.Contains(t, rendered.HTMLBody, "https://cdn.example.com/logo.png")
		if strings.HasPrefix(tpl.SceneCode, "auth.") {
			require.Contains(t, rendered.HTMLBody, vars["code"])
			require.Contains(t, rendered.TextBody, vars["code"])
		}
	}
}

func TestValidateTemplate_VariableContractAndHeaderInjection(t *testing.T) {
	tpl, err := DefaultTemplate(SceneAuthResetPasswordCode, LocaleZHCN)
	require.NoError(t, err)

	// 1. 缺少必选变量 {{code}} -> 48409
	missingCode := tpl
	missingCode.Structured.BodyNote = "有效期 {{expiresMinutes}} 分钟"
	missing, unknown, err := ValidateTemplate(missingCode)
	require.Error(t, err)
	require.Equal(t, []string{"code"}, missing)
	require.Empty(t, unknown)
	var ce *xerr.CodeError
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailTemplateInvalid, ce.GetCode())

	// 2. 包含未授权变量 {{password}} 及非法占位符 {{bad-name}} -> 48409
	unknownVar := tpl
	unknownVar.Structured.Intro = "密码 {{password}} {{bad-name}}"
	missing, unknown, err = ValidateTemplate(unknownVar)
	require.Error(t, err)
	require.Empty(t, missing)
	require.Equal(t, []string{"bad-name", "password"}, unknown)
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailTemplateInvalid, ce.GetCode())

	// 3. 未知场景 -> 48408
	badScene := tpl
	badScene.SceneCode = "unknown.scene"
	_, _, err = ValidateTemplate(badScene)
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailTemplateNotFound, ce.GetCode())

	// 4. 主题换行注入 -> 48411
	badSubject := tpl
	badSubject.Subject = "重置验证码\r\nBcc: evil@example.com"
	_, _, err = ValidateTemplate(badSubject)
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailHeaderInjection, ce.GetCode())

	// 5. 运行时变量试图向主题注入换行 -> 48411
	_, err = RenderTemplate(tpl, DefaultBrandProfile(), map[string]string{
		"code":      "123456",
		"brandName": "Blade\nInjected: yes",
	})
	require.True(t, errors.As(err, &ce))
	require.Equal(t, xerr.MailHeaderInjection, ce.GetCode())
}

func TestRenderTemplate_TEXTFormatAndCustomHTMLSanitizer(t *testing.T) {
	// 1. TEXT 格式仅输出纯文本
	textSpec := TemplateSpec{
		SceneCode:  SceneAuthLoginCode,
		Locale:     LocaleENUS,
		Format:     FormatTEXT,
		EditMode:   EditModeStructured,
		Subject:    "[{{brandName}}] Code",
		CustomText: "Your login code is {{code}} (valid {{expiresMinutes}} min).",
	}
	renderedText, err := RenderTemplate(textSpec, DefaultBrandProfile(), map[string]string{
		"code":           "654321",
		"expiresMinutes": "5",
	})
	require.NoError(t, err)
	require.Equal(t, FormatTEXT, renderedText.Format)
	require.Empty(t, renderedText.HTMLBody)
	require.Equal(t, "Your login code is 654321 (valid 5 min).", renderedText.TextBody)

	// 2. CUSTOM_HTML 剥离危险脚本、事件属性、非法协议并转义变量值
	maliciousSpec := TemplateSpec{
		SceneCode: SceneAuthLoginCode,
		Locale:    LocaleZHCN,
		Format:    FormatHTML,
		EditMode:  EditModeCustomHTML,
		Subject:   "【{{brandName}}】登录验证码",
		CustomHTML: `
<div style="padding:16px;background:url(javascript:alert(1));color:#111827;" onclick="alert(1)">
  <script>alert("xss")</script>
  <style>body { background-image: url(https://evil.test/x); }</style>
  <iframe src="https://evil.test"></iframe>
  <svg onload="alert(2)"><circle/></svg>
  <p>欢迎使用 <strong>{{brandName}}</strong></p>
  <p>您的验证码是 <b>{{code}}</b></p>
  <img src="https://cdn.example.com/ok.png" alt="logo" width="120" onerror="alert(3)">
  <img src="javascript:alert(4)" alt="bad-js">
  <img src="data:image/svg+xml,<svg onload=alert(6)>" alt="bad-data">
  <img src="http://insecure.example.com/a.png" alt="bad-http">
  <a href="https://help.example.com" onclick="steal()">帮助中心</a>
  <a href="javascript:alert(5)">恶意链接</a>
  <a href="java&#x09;script:alert(7)">实体混淆链接</a>
  <a href="&#106;avascript:alert(8)">十进制实体链接</a>
  <a href="mailto:support@example.com">联系客服</a>
</div>`,
	}
	renderedHTML, err := RenderTemplate(maliciousSpec, DefaultBrandProfile(), map[string]string{
		"code":      "998877",
		"brandName": `<script>alert("var")</script>Blade`,
	})
	require.NoError(t, err)
	require.Equal(t, FormatHTML, renderedHTML.Format)

	// 断言危险脚本与事件属性完全被剥离。
	lower := strings.ToLower(renderedHTML.HTMLBody)
	require.NotContains(t, lower, "<script")
	require.NotContains(t, lower, `alert("xss")`)
	require.NotContains(t, lower, "<iframe")
	require.NotContains(t, lower, "<svg")
	require.NotContains(t, lower, "<style")
	require.NotContains(t, lower, "onerror")
	require.NotContains(t, lower, "onclick")
	require.NotContains(t, lower, "onload")
	require.NotContains(t, lower, "javascript:")
	require.NotContains(t, lower, "data:image")
	require.NotContains(t, lower, "alert(6)")
	require.NotContains(t, lower, "alert(7)")
	require.NotContains(t, lower, "alert(8)")
	require.NotContains(t, lower, "http://insecure.example.com")

	// 断言动态变量中的 HTML 被安全转义。
	require.Contains(t, renderedHTML.HTMLBody, "&lt;script&gt;alert(&#34;var&#34;)&lt;/script&gt;Blade")
	// 断言合法白名单标签、HTTPS 图片、HTTPS/mailto 链接与安全样式被保留。
	require.Contains(t, renderedHTML.HTMLBody, "<b>998877</b>")
	require.Contains(t, renderedHTML.HTMLBody, `<img src="https://cdn.example.com/ok.png" alt="logo" width="120">`)
	require.Contains(t, renderedHTML.HTMLBody, `<a href="https://help.example.com" target="_blank" rel="noopener noreferrer">帮助中心</a>`)
	require.Contains(t, renderedHTML.HTMLBody, `<a href="mailto:support@example.com">联系客服</a>`)
	// 断言自动生成的纯文本降级正文存在且不含 HTML 标签。
	require.Contains(t, renderedHTML.TextBody, "998877")
	require.NotContains(t, renderedHTML.TextBody, "<div")
}

func TestSafeSubjectPreview_NeverLeaksVerificationCode(t *testing.T) {
	// 即使渲染主题中带了验证码，ephemeral=true 也必须固定输出场景脱敏标题。
	preview := SafeSubjectPreview(SceneAuthLoginCode, LocaleZHCN, "您的验证码是 482916", true)
	require.Equal(t, "登录验证码通知", preview)
	require.NotContains(t, preview, "482916")

	previewEN := SafeSubjectPreview(SceneAuthResetPasswordCode, LocaleENUS, "Code 999111", true)
	require.Equal(t, "Password reset verification code", previewEN)
	require.NotContains(t, previewEN, "999111")

	testPreview := SafeSubjectPreview(SceneSystemTestMail, LocaleZHCN, "【Blade】邮件通道连通性测试", false)
	require.Equal(t, "【Blade】邮件通道连通性测试", testPreview)

	alertPreview := SafeSubjectPreview(SceneNotificationAlert, LocaleZHCN, "【Blade】退款待审核", false)
	require.Equal(t, "【Blade】退款待审核", alertPreview)
	digestPreview := SafeSubjectPreview(SceneNotificationDigest, LocaleENUS, "[Blade] Digest (3)", false)
	require.Equal(t, "[Blade] Digest (3)", digestPreview)
}

func TestValidateBrandProfile_Errors(t *testing.T) {
	valid := DefaultBrandProfile()
	require.NoError(t, ValidateBrandProfile(valid))

	badLogo := valid
	badLogo.LogoURL = "http://example.com/logo.png"
	require.Error(t, ValidateBrandProfile(badLogo))

	badColor := valid
	badColor.PrimaryColor = "red"
	require.Error(t, ValidateBrandProfile(badColor))

	badHeader := valid
	badHeader.DefaultFromName = "Blade\r\nX-Inject: 1"
	var ce *xerr.CodeError
	require.True(t, errors.As(ValidateBrandProfile(badHeader), &ce))
	require.Equal(t, xerr.MailHeaderInjection, ce.GetCode())
}

func TestRenderTemplate_NotificationAlertSanitizedHTMLNotDoubleEscaped(t *testing.T) {
	brand := DefaultBrandProfile()
	tpl, err := DefaultTemplate(SceneNotificationAlert, LocaleZHCN)
	require.NoError(t, err)

	vars := map[string]string{
		"title":      `<script>x</script>退款审批`,
		"summary":    `订单 <b>重要</b> <script>alert(1)</script><img/onerror=alert(2)> 已提交`,
		"actionUrl":  `https://app.example.com/orders?a=1&b=<b>2</b>`,
		"occurredAt": `2026-12-23 10:00:00 UTC`,
	}

	rendered, err := RenderTemplate(tpl, brand, vars)
	require.NoError(t, err)
	require.Contains(t, rendered.HTMLBody, "<b>重要</b>")
	require.NotContains(t, rendered.HTMLBody, "&lt;b&gt;重要&lt;/b&gt;")
	require.NotContains(t, strings.ToLower(rendered.HTMLBody), "<script")
	require.NotContains(t, strings.ToLower(rendered.HTMLBody), "onerror=")
	// title 与 actionUrl 仍须严格 HTML 转义
	require.Contains(t, rendered.HTMLBody, "&lt;script&gt;x&lt;/script&gt;退款审批")
	require.Contains(t, rendered.HTMLBody, "&lt;b&gt;2&lt;/b&gt;")

	// CUSTOM_HTML 模式下 summary 同样不二次转义且清洗危险标签
	customTpl := tpl
	customTpl.EditMode = EditModeCustomHTML
	customTpl.CustomHTML = `<div><h2>{{title}}</h2><p>{{summary}}</p><a href="{{actionUrl}}">查看</a></div>`
	renderedCustom, err := RenderTemplate(customTpl, brand, vars)
	require.NoError(t, err)
	require.Contains(t, renderedCustom.HTMLBody, "<b>重要</b>")
	require.NotContains(t, renderedCustom.HTMLBody, "&lt;b&gt;重要&lt;/b&gt;")
	require.NotContains(t, strings.ToLower(renderedCustom.HTMLBody), "<script")
	require.NotContains(t, strings.ToLower(renderedCustom.HTMLBody), "onerror=")
}
