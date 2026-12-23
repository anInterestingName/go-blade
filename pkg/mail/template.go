package mail

import (
	"bytes"
	"fmt"
	htmltemplate "html/template"
	"regexp"
	"slices"
	"strings"

	"github.com/go-blade/pkg/xerr"
)

var (
	placeholderTokenPattern = regexp.MustCompile(`\{\{([^{}]*)\}\}`)
	validVarNamePattern     = regexp.MustCompile(`^[a-zA-Z0-9_]+$`)
)

// ExtractVariables 提取文本中全部 {{var}} 占位符，分别返回合法变量名列表与非法占位符列表（均去重保序）。
func ExtractVariables(texts ...string) (valid []string, invalid []string) {
	seenValid := make(map[string]bool)
	seenInvalid := make(map[string]bool)
	for _, text := range texts {
		matches := placeholderTokenPattern.FindAllStringSubmatch(text, -1)
		for _, m := range matches {
			if len(m) < 2 {
				continue
			}
			raw := m[1]
			if validVarNamePattern.MatchString(raw) {
				if !seenValid[raw] {
					seenValid[raw] = true
					valid = append(valid, raw)
				}
			} else {
				token := strings.TrimSpace(raw)
				if token == "" {
					token = "{}"
				}
				if !seenInvalid[token] {
					seenInvalid[token] = true
					invalid = append(invalid, token)
				}
			}
		}
	}
	return valid, invalid
}

// ValidateTemplate 校验模板场景、语言、格式、编辑模式、邮件头安全以及场景变量白名单与必选变量契约。
func ValidateTemplate(spec TemplateSpec) (missingRequired []string, unknownVars []string, err error) {
	scene, ok := LookupScene(spec.SceneCode)
	if !ok {
		return nil, nil, xerr.NewCode(xerr.MailTemplateNotFound)
	}
	if !IsSupportedLocale(spec.Locale) {
		return nil, nil, xerr.NewCodeError(xerr.MailTemplateInvalid, "不支持的模板语言，仅支持 zh-CN 或 en-US")
	}
	if spec.Format != FormatHTML && spec.Format != FormatTEXT {
		return nil, nil, xerr.NewCodeError(xerr.MailTemplateInvalid, "不支持的邮件发送格式，仅支持 HTML 或 TEXT")
	}
	if spec.EditMode != EditModeStructured && spec.EditMode != EditModeCustomHTML {
		return nil, nil, xerr.NewCodeError(xerr.MailTemplateInvalid, "不支持的模板编辑模式，仅支持 STRUCTURED 或 CUSTOM_HTML")
	}
	if err := ValidateHeaderValue("subject", spec.Subject); err != nil {
		return nil, nil, err
	}
	if strings.TrimSpace(spec.Subject) == "" {
		return nil, nil, xerr.NewCodeError(xerr.MailTemplateInvalid, "邮件主题模板不能为空")
	}

	allowed := make(map[string]bool, len(scene.Variables))
	for _, v := range scene.Variables {
		allowed[v.Name] = true
	}

	var primaryTexts []string
	var allTexts []string
	primaryTexts = append(primaryTexts, spec.Subject)
	allTexts = append(allTexts, spec.Subject)

	switch {
	case spec.Format == FormatTEXT:
		if strings.TrimSpace(spec.CustomText) != "" {
			primaryTexts = append(primaryTexts, spec.CustomText)
			allTexts = append(allTexts, spec.CustomText)
		} else {
			structuredTexts := structuredFieldsSlice(spec.Structured)
			primaryTexts = append(primaryTexts, structuredTexts...)
			allTexts = append(allTexts, structuredTexts...)
		}
	case spec.EditMode == EditModeCustomHTML:
		if strings.TrimSpace(spec.CustomHTML) == "" {
			return nil, nil, xerr.NewCodeError(xerr.MailTemplateInvalid, "CUSTOM_HTML 模式下自定义 HTML 源码不能为空")
		}
		primaryTexts = append(primaryTexts, spec.CustomHTML)
		allTexts = append(allTexts, spec.CustomHTML)
		if strings.TrimSpace(spec.CustomText) != "" {
			allTexts = append(allTexts, spec.CustomText)
		}
	default:
		structuredTexts := structuredFieldsSlice(spec.Structured)
		primaryTexts = append(primaryTexts, structuredTexts...)
		allTexts = append(allTexts, structuredTexts...)
		if strings.TrimSpace(spec.CustomText) != "" {
			allTexts = append(allTexts, spec.CustomText)
		}
	}

	allValid, allInvalid := ExtractVariables(allTexts...)
	seenUnknown := make(map[string]bool)
	for _, inv := range allInvalid {
		if !seenUnknown[inv] {
			seenUnknown[inv] = true
			unknownVars = append(unknownVars, inv)
		}
	}
	for _, v := range allValid {
		if !allowed[v] && !seenUnknown[v] {
			seenUnknown[v] = true
			unknownVars = append(unknownVars, v)
		}
	}

	primaryValid, _ := ExtractVariables(primaryTexts...)
	presentPrimary := make(map[string]bool, len(primaryValid))
	for _, v := range primaryValid {
		presentPrimary[v] = true
	}
	for _, v := range scene.Variables {
		if v.Required && !presentPrimary[v.Name] {
			missingRequired = append(missingRequired, v.Name)
		}
	}

	if len(unknownVars) > 0 || len(missingRequired) > 0 {
		var parts []string
		if len(missingRequired) > 0 {
			parts = append(parts, fmt.Sprintf("缺少必选变量: %s", strings.Join(missingRequired, ", ")))
		}
		if len(unknownVars) > 0 {
			parts = append(parts, fmt.Sprintf("包含未授权变量: %s", strings.Join(unknownVars, ", ")))
		}
		return missingRequired, unknownVars, xerr.NewCodeError(xerr.MailTemplateInvalid, strings.Join(parts, "；"))
	}
	return nil, nil, nil
}

// RenderTemplate 校验并渲染模板，生成安全的主题、HTML 正文（600px 响应式母版或清洗后自定义 HTML）及纯文本降级正文。
func RenderTemplate(spec TemplateSpec, brand BrandProfile, vars map[string]string) (RenderedMail, error) {
	if _, _, err := ValidateTemplate(spec); err != nil {
		return RenderedMail{}, err
	}
	safeBrand := normalizeBrandForRender(brand)
	mergedVars := mergeRenderVariables(safeBrand, vars)

	renderedSubject := substitutePlaceholders(spec.Subject, mergedVars, false)
	if err := ValidateHeaderValue("subject", renderedSubject); err != nil {
		return RenderedMail{}, err
	}

	if spec.Format == FormatTEXT {
		var textBody string
		if strings.TrimSpace(spec.CustomText) != "" {
			textBody = substitutePlaceholders(spec.CustomText, mergedVars, false)
		} else {
			textBody = renderStructuredPlainText(spec.Structured, safeBrand, mergedVars)
		}
		return RenderedMail{
			Subject:  renderedSubject,
			HTMLBody: "",
			TextBody: strings.TrimSpace(textBody),
			Format:   FormatTEXT,
		}, nil
	}

	// FormatHTML
	if spec.EditMode == EditModeCustomHTML {
		var escapedHTML string
		if spec.SceneCode == SceneNotificationAlert {
			escapedHTML = substitutePlaceholdersWithSanitizedVar(spec.CustomHTML, mergedVars, "summary", false)
		} else {
			escapedHTML = substitutePlaceholders(spec.CustomHTML, mergedVars, true)
		}
		sanitizedHTML := SanitizeHTML(escapedHTML)
		var textBody string
		if strings.TrimSpace(spec.CustomText) != "" {
			textBody = substitutePlaceholders(spec.CustomText, mergedVars, false)
		} else {
			textBody = HTMLToPlainText(sanitizedHTML)
		}
		return RenderedMail{
			Subject:  renderedSubject,
			HTMLBody: sanitizedHTML,
			TextBody: strings.TrimSpace(textBody),
			Format:   FormatHTML,
		}, nil
	}

	// FormatHTML + EditModeStructured
	htmlBody, err := renderStructuredMasterHTML(spec.SceneCode, NormalizeLocale(spec.Locale), spec.Structured, safeBrand, mergedVars)
	if err != nil {
		return RenderedMail{}, err
	}
	var textBody string
	if strings.TrimSpace(spec.CustomText) != "" {
		textBody = substitutePlaceholders(spec.CustomText, mergedVars, false)
	} else {
		textBody = renderStructuredPlainText(spec.Structured, safeBrand, mergedVars)
	}
	return RenderedMail{
		Subject:  renderedSubject,
		HTMLBody: htmlBody,
		TextBody: strings.TrimSpace(textBody),
		Format:   FormatHTML,
	}, nil
}

func structuredFieldsSlice(st StructuredTemplate) []string {
	return []string{st.Heading, st.Intro, st.HighlightLabel, st.BodyNote, st.SecurityNotice}
}

func normalizeBrandForRender(b BrandProfile) BrandProfile {
	def := DefaultBrandProfile()
	out := BrandProfile{
		BrandName:       strings.TrimSpace(b.BrandName),
		LogoURL:         strings.TrimSpace(b.LogoURL),
		PrimaryColor:    strings.TrimSpace(b.PrimaryColor),
		DefaultFromName: strings.TrimSpace(b.DefaultFromName),
		FooterText:      strings.TrimSpace(b.FooterText),
		SupportEmail:    strings.TrimSpace(b.SupportEmail),
		SupportURL:      strings.TrimSpace(b.SupportURL),
	}
	if out.BrandName == "" {
		out.BrandName = def.BrandName
	}
	if !hexColorPattern.MatchString(out.PrimaryColor) {
		out.PrimaryColor = def.PrimaryColor
	}
	if safeLogo, ok := sanitizeHTTPSMediaURL(out.LogoURL); ok {
		out.LogoURL = safeLogo
	} else {
		out.LogoURL = ""
	}
	if safeSupport, _, ok := sanitizeLinkHref(out.SupportURL); ok && strings.HasPrefix(safeSupport, "https://") {
		out.SupportURL = safeSupport
	} else {
		out.SupportURL = ""
	}
	if _, err := ValidateEmailAddress(out.SupportEmail); err != nil {
		out.SupportEmail = ""
	}
	return out
}

func mergeRenderVariables(brand BrandProfile, vars map[string]string) map[string]string {
	merged := make(map[string]string, len(vars)+2)
	for k, v := range vars {
		merged[k] = v
	}
	if strings.TrimSpace(merged["brandName"]) == "" {
		merged["brandName"] = brand.BrandName
	}
	if strings.TrimSpace(merged["supportEmail"]) == "" && brand.SupportEmail != "" {
		merged["supportEmail"] = brand.SupportEmail
	}
	return merged
}

func substitutePlaceholders(tmpl string, vars map[string]string, escapeHTML bool) string {
	return placeholderTokenPattern.ReplaceAllStringFunc(tmpl, func(match string) string {
		key := match[2 : len(match)-2]
		val, ok := vars[key]
		if !ok {
			return ""
		}
		if escapeHTML {
			return htmltemplate.HTMLEscapeString(val)
		}
		return val
	})
}

// substitutePlaceholdersWithSanitizedVar 将指定变量（如通知摘要 summary）经 HTML5 AST 白名单清洗后原样保留安全标签，
// 其余变量严格执行 HTML 转义；当 escapeLiteral 为 true 时同时转义模板字面文本，确保安全写入 htmltemplate.HTML。
func substitutePlaceholdersWithSanitizedVar(tmpl string, vars map[string]string, htmlVar string, escapeLiteral bool) string {
	var out strings.Builder
	last := 0
	for _, loc := range placeholderTokenPattern.FindAllStringIndex(tmpl, -1) {
		lit := tmpl[last:loc[0]]
		if escapeLiteral {
			out.WriteString(htmltemplate.HTMLEscapeString(lit))
		} else {
			out.WriteString(lit)
		}
		key := tmpl[loc[0]+2 : loc[1]-2]
		if val, ok := vars[key]; ok {
			if key == htmlVar {
				out.WriteString(SanitizeHTML(val))
			} else {
				out.WriteString(htmltemplate.HTMLEscapeString(val))
			}
		}
		last = loc[1]
	}
	tail := tmpl[last:]
	if escapeLiteral {
		out.WriteString(htmltemplate.HTMLEscapeString(tail))
	} else {
		out.WriteString(tail)
	}
	return out.String()
}

func renderStructuredPlainText(st StructuredTemplate, brand BrandProfile, vars map[string]string) string {
	var lines []string
	if heading := strings.TrimSpace(substitutePlaceholders(st.Heading, vars, false)); heading != "" {
		lines = append(lines, heading)
	}
	if intro := strings.TrimSpace(substitutePlaceholders(st.Intro, vars, false)); intro != "" {
		lines = append(lines, intro)
	}
	if code := strings.TrimSpace(vars["code"]); code != "" {
		label := strings.TrimSpace(substitutePlaceholders(st.HighlightLabel, vars, false))
		if label != "" {
			lines = append(lines, fmt.Sprintf("%s: %s", label, code))
		} else {
			lines = append(lines, code)
		}
	}
	if note := strings.TrimSpace(substitutePlaceholders(st.BodyNote, vars, false)); note != "" {
		lines = append(lines, note)
	}
	if notice := strings.TrimSpace(substitutePlaceholders(st.SecurityNotice, vars, false)); notice != "" {
		lines = append(lines, notice)
	}
	var footer []string
	if brand.FooterText != "" {
		footer = append(footer, brand.FooterText)
	} else {
		footer = append(footer, brand.BrandName)
	}
	if brand.SupportEmail != "" {
		footer = append(footer, brand.SupportEmail)
	}
	if brand.SupportURL != "" {
		footer = append(footer, brand.SupportURL)
	}
	if len(footer) > 0 {
		lines = append(lines, "---", strings.Join(footer, " | "))
	}
	return strings.Join(lines, "\n\n")
}

type masterTemplateData struct {
	Locale         string
	BrandName      string
	LogoURL        string
	PrimaryColor   htmltemplate.CSS
	Heading        string
	Intro          string
	HighlightLabel string
	HighlightCode  string
	BodyNote       string
	BodyNoteHTML   htmltemplate.HTML
	SecurityNotice string
	FooterText     string
	SupportEmail   string
	SupportURL     string
}

var masterHTMLTemplate = htmltemplate.Must(htmltemplate.New("mail-master").Parse(`<!DOCTYPE html>
<html lang="{{.Locale}}">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body style="margin:0;padding:24px 12px;background-color:#F5F7FA;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,'PingFang SC','Microsoft YaHei',sans-serif;color:#1F2329;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="border-collapse:collapse;background-color:#F5F7FA;">
<tr>
<td align="center" style="padding:0;">
<table role="presentation" width="600" cellpadding="0" cellspacing="0" border="0" style="width:100%;max-width:600px;border-collapse:collapse;background-color:#FFFFFF;border:1px solid #E5E7EB;border-radius:12px;overflow:hidden;">
<tr>
<td style="height:4px;background-color:{{.PrimaryColor}};font-size:0;line-height:0;">&nbsp;</td>
</tr>
<tr>
<td style="padding:28px 32px 16px 32px;">
{{if .LogoURL}}<img src="{{.LogoURL}}" alt="{{.BrandName}}" height="32" style="display:block;height:32px;max-width:180px;margin:0 0 12px 0;border:0;">{{end}}
<div style="font-size:15px;font-weight:600;color:{{.PrimaryColor}};letter-spacing:0.2px;">{{.BrandName}}</div>
{{if .Heading}}<h1 style="margin:12px 0 0 0;font-size:22px;line-height:1.35;font-weight:600;color:#111827;">{{.Heading}}</h1>{{end}}
</td>
</tr>
<tr>
<td style="padding:8px 32px 24px 32px;font-size:15px;line-height:1.65;color:#374151;">
{{if .Intro}}<p style="margin:0 0 20px 0;">{{.Intro}}</p>{{end}}
{{if .HighlightCode}}
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="border-collapse:collapse;margin:0 0 20px 0;background-color:#F8FAFC;border:1px solid #E2E8F0;border-radius:8px;">
<tr>
<td align="center" style="padding:20px 16px;">
{{if .HighlightLabel}}<div style="font-size:12px;color:#64748B;margin-bottom:8px;letter-spacing:0.5px;">{{.HighlightLabel}}</div>{{end}}
<div style="font-family:ui-monospace,SFMono-Regular,Menlo,Monaco,Consolas,monospace;font-size:30px;font-weight:700;letter-spacing:6px;color:{{.PrimaryColor}};">{{.HighlightCode}}</div>
</td>
</tr>
</table>
{{else if .HighlightLabel}}
<div style="margin:0 0 10px 0;font-size:13px;font-weight:600;color:{{.PrimaryColor}};">{{.HighlightLabel}}</div>
{{end}}
{{if .BodyNoteHTML}}<p style="margin:0 0 16px 0;font-size:14px;line-height:1.6;color:#374151;">{{.BodyNoteHTML}}</p>{{else if .BodyNote}}<p style="margin:0 0 16px 0;font-size:14px;line-height:1.6;color:#374151;">{{.BodyNote}}</p>{{end}}
{{if .SecurityNotice}}<p style="margin:0;padding:12px 14px;background-color:#FFFBEB;border:1px solid #FDE68A;border-radius:6px;font-size:13px;line-height:1.55;color:#92400E;">{{.SecurityNotice}}</p>{{end}}
</td>
</tr>
<tr>
<td style="padding:18px 32px 24px 32px;border-top:1px solid #F1F5F9;font-size:12px;line-height:1.6;color:#6B7280;">
<div>{{if .FooterText}}{{.FooterText}}{{else}}{{.BrandName}}{{end}}</div>
{{if or .SupportEmail .SupportURL}}
<div style="margin-top:6px;">
{{if .SupportEmail}}<a href="mailto:{{.SupportEmail}}" style="color:{{.PrimaryColor}};text-decoration:none;">{{.SupportEmail}}</a>{{end}}
{{if and .SupportEmail .SupportURL}} &middot; {{end}}
{{if .SupportURL}}<a href="{{.SupportURL}}" target="_blank" rel="noopener noreferrer" style="color:{{.PrimaryColor}};text-decoration:none;">{{.SupportURL}}</a>{{end}}
</div>
{{end}}
</td>
</tr>
</table>
</td>
</tr>
</table>
</body>
</html>`))

func renderStructuredMasterHTML(sceneCode, locale string, st StructuredTemplate, brand BrandProfile, vars map[string]string) (string, error) {
	data := masterTemplateData{
		Locale:         locale,
		BrandName:      brand.BrandName,
		LogoURL:        brand.LogoURL,
		PrimaryColor:   htmltemplate.CSS(brand.PrimaryColor),
		Heading:        strings.TrimSpace(substitutePlaceholders(st.Heading, vars, false)),
		Intro:          strings.TrimSpace(substitutePlaceholders(st.Intro, vars, false)),
		HighlightLabel: strings.TrimSpace(substitutePlaceholders(st.HighlightLabel, vars, false)),
		HighlightCode:  strings.TrimSpace(vars["code"]),
		SecurityNotice: strings.TrimSpace(substitutePlaceholders(st.SecurityNotice, vars, false)),
		FooterText:     brand.FooterText,
		SupportEmail:   brand.SupportEmail,
		SupportURL:     brand.SupportURL,
	}
	if sceneCode == SceneNotificationAlert {
		data.BodyNoteHTML = htmltemplate.HTML(strings.TrimSpace(substitutePlaceholdersWithSanitizedVar(st.BodyNote, vars, "summary", true)))
	} else {
		data.BodyNote = strings.TrimSpace(substitutePlaceholders(st.BodyNote, vars, false))
	}
	var buf bytes.Buffer
	if err := masterHTMLTemplate.Execute(&buf, data); err != nil {
		return "", xerr.NewCodeError(xerr.MailTemplateInvalid, "渲染结构化邮件模板失败")
	}
	return buf.String(), nil
}

// ValidateTemplateVarsSubset 辅助检查自定义变量名是否全部属于指定场景白名单（供调用方快速校验）。
func ValidateTemplateVarsSubset(sceneCode string, names []string) []string {
	scene, ok := LookupScene(sceneCode)
	if !ok {
		return slices.Clone(names)
	}
	allowed := make(map[string]bool, len(scene.Variables))
	for _, v := range scene.Variables {
		allowed[v.Name] = true
	}
	var unknown []string
	for _, n := range names {
		if !allowed[n] {
			unknown = append(unknown, n)
		}
	}
	return unknown
}
