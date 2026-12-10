// Package server 实现 AI 提示词无执行模板解析、类型安全变量校验、SHA-256 快照摘要与非递归字面量渲染引擎。
package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
)

const (
	// PromptTypeGeneral 通用提示词类型
	PromptTypeGeneral = "GENERAL"
	// PromptTypeSystem 系统提示词类型
	PromptTypeSystem = "SYSTEM"
	// PromptTypeText 文本提示词类型
	PromptTypeText = "TEXT"
	// PromptTypeImage 图像提示词类型
	PromptTypeImage = "IMAGE"

	// PublishModeManual 普通手工发布模式 (1)
	PublishModeManual = 1
	// PublishModeAuto 保存即自动发布模式 (2)
	PublishModeAuto = 2

	// PromptStatusDraft 草稿态 (0)
	PromptStatusDraft = 0
	// PromptStatusPublished 已发布可用态 (1)
	PromptStatusPublished = 1
	// PromptStatusDisabled 已停用态 (2)
	PromptStatusDisabled = 2

	// VersionSourcePublish 普通手工发布来源 (1)
	VersionSourcePublish = 1
	// VersionSourceRollback 历史版本回滚来源 (2)
	VersionSourceRollback = 2
	// VersionSourceAutoPublish 自动发布来源 (3)
	VersionSourceAutoPublish = 3

	// VarTypeText 单行文本变量类型
	VarTypeText = "TEXT"
	// VarTypeMultilineText 多行文本变量类型
	VarTypeMultilineText = "MULTILINE_TEXT"
	// VarTypeNumber 数字变量类型
	VarTypeNumber = "NUMBER"
	// VarTypeBoolean 布尔变量类型
	VarTypeBoolean = "BOOLEAN"

	// ReservedPromptCodeImageReverse 保留系统分析策略编码
	ReservedPromptCodeImageReverse = "image_prompt_reverse"
)

var (
	promptCodeRegex   = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	variableNameRegex = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,63}$`)
	templateTokenRe   = regexp.MustCompile(`\{\{([^{}]*)\}\}`)
	validTokenRe      = regexp.MustCompile(`\{\{([A-Za-z][A-Za-z0-9_]{0,63})\}\}`)
)

// PromptVariableDef 表示提示词有序变量定义的严格结构（保留原始 JSON 类型与定义顺序）。
type PromptVariableDef struct {
	Name         string `json:"name"`
	DisplayName  string `json:"displayName"`
	Type         string `json:"type"`
	Required     *bool  `json:"required"`
	DefaultValue any    `json:"defaultValue"`
	ExampleValue any    `json:"exampleValue"`
	MaxLength    *int   `json:"maxLength,omitempty"`
	Description  string `json:"description,omitempty"`
}

func promptTypeLabel(code string) (string, bool) {
	switch strings.TrimSpace(code) {
	case PromptTypeGeneral:
		return "通用", true
	case PromptTypeSystem:
		return "系统", true
	case PromptTypeText:
		return "文本", true
	case PromptTypeImage:
		return "图像", true
	default:
		return "", false
	}
}

func publishModeLabel(mode int) (string, bool) {
	switch mode {
	case PublishModeManual:
		return "普通发布", true
	case PublishModeAuto:
		return "自动发布", true
	default:
		return "", false
	}
}

func promptStatusLabel(st int) string {
	switch st {
	case PromptStatusDraft:
		return "草稿"
	case PromptStatusPublished:
		return "已发布"
	case PromptStatusDisabled:
		return "已停用"
	default:
		return fmt.Sprintf("未知状态 (%d)", st)
	}
}

func versionSourceLabel(src int) string {
	switch src {
	case VersionSourcePublish:
		return "普通发布"
	case VersionSourceRollback:
		return "回滚发布"
	case VersionSourceAutoPublish:
		return "自动发布"
	default:
		return fmt.Sprintf("未知来源 (%d)", src)
	}
}

func calculatePromptContentHash(code, name, promptType, fixed, userTpl, variableSchema string) string {
	// JSON 数组保留字段边界，防止含换行的不同快照得到同一摘要输入。
	canonical, _ := json.Marshal([]string{code, name, promptType, fixed, userTpl, variableSchema})
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])
}

func decodeVariableDefs(rawJSON string) ([]PromptVariableDef, error) {
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" || trimmed == "null" {
		return []PromptVariableDef{}, nil
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var defs []PromptVariableDef
	if err := dec.Decode(&defs); err != nil {
		return nil, err
	}
	return defs, nil
}

func encodeVariableDefs(defs []PromptVariableDef) (string, error) {
	if defs == nil {
		defs = []PromptVariableDef{}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(defs); err != nil {
		return "", err
	}
	return strings.TrimSpace(buf.String()), nil
}

func decodeTestVariablesMap(rawJSON string) (map[string]any, error) {
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" || trimmed == "null" {
		return map[string]any{}, nil
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var values map[string]any
	if err := dec.Decode(&values); err != nil {
		return nil, err
	}
	if values == nil {
		values = map[string]any{}
	}
	return values, nil
}

type templateParseResult struct {
	references []string
	errors     []*aiv1.PromptValidationIssue
}

func parseTemplateTokens(field, tpl string) templateParseResult {
	var out templateParseResult
	if tpl == "" {
		return out
	}
	matches := templateTokenRe.FindAllStringSubmatchIndex(tpl, -1)
	var unmatched strings.Builder
	lastIdx := 0
	for _, m := range matches {
		unmatched.WriteString(tpl[lastIdx:m[0]])
		rawName := tpl[m[2]:m[3]]
		if variableNameRegex.MatchString(rawName) {
			out.references = append(out.references, rawName)
		} else {
			out.errors = append(out.errors, &aiv1.PromptValidationIssue{
				Field:        field,
				VariableName: rawName,
				Message:      "变量标记名称不合法",
			})
		}
		lastIdx = m[1]
	}
	unmatched.WriteString(tpl[lastIdx:])
	rem := unmatched.String()
	if strings.Contains(rem, "{{") || strings.Contains(rem, "}}") {
		out.errors = append(out.errors, &aiv1.PromptValidationIssue{
			Field:   field,
			Message: "模板包含未闭合或无法解析的双花括号",
		})
	}
	return out
}

type promptValidationOutcome struct {
	definitions    map[string]PromptVariableDef
	orderedNames   []string
	references     []string
	resolvedValues map[string]string
	errors         []*aiv1.PromptValidationIssue
	warnings       []*aiv1.PromptValidationIssue
}

func (o *promptValidationOutcome) isValid() bool {
	return len(o.errors) == 0
}

func isTextVarType(varType string) bool {
	return varType == VarTypeText || varType == VarTypeMultilineText
}

func isSupportedVarType(varType string) bool {
	switch varType {
	case VarTypeText, VarTypeMultilineText, VarTypeNumber, VarTypeBoolean:
		return true
	default:
		return false
	}
}

func validateTypedValue(def PromptVariableDef, val any) (string, string) {
	switch def.Type {
	case VarTypeText, VarTypeMultilineText:
		strVal, ok := val.(string)
		if !ok {
			return "", "类型与定义不匹配"
		}
		if def.MaxLength != nil && utf8.RuneCountInString(strVal) > *def.MaxLength {
			return "", "长度超过变量最大限制"
		}
		return strVal, ""
	case VarTypeNumber:
		switch n := val.(type) {
		case json.Number:
			if _, err := n.Float64(); err != nil {
				return "", "类型与定义不匹配"
			}
			return n.String(), ""
		case float64:
			return fmt.Sprintf("%v", n), ""
		case int:
			return fmt.Sprintf("%d", n), ""
		case int64:
			return fmt.Sprintf("%d", n), ""
		default:
			return "", "类型与定义不匹配"
		}
	case VarTypeBoolean:
		b, ok := val.(bool)
		if !ok {
			return "", "类型与定义不匹配"
		}
		if b {
			return "true", ""
		}
		return "false", ""
	default:
		return "", "不支持的变量类型"
	}
}

func validatePromptTemplate(
	fixed, userTpl string,
	defs []PromptVariableDef,
	strictReferences bool,
	maxFixedLen, maxUserLen, maxVarCount int,
) *promptValidationOutcome {
	res := &promptValidationOutcome{
		definitions:    make(map[string]PromptVariableDef, len(defs)),
		resolvedValues: make(map[string]string, len(defs)),
		errors:         make([]*aiv1.PromptValidationIssue, 0),
		warnings:       make([]*aiv1.PromptValidationIssue, 0),
	}

	if strings.TrimSpace(fixed) == "" && strings.TrimSpace(userTpl) == "" {
		res.errors = append(res.errors, &aiv1.PromptValidationIssue{
			Field:   "content",
			Message: "固定指令和用户模板不能同时为空",
		})
	}
	if utf8.RuneCountInString(fixed) > maxFixedLen {
		res.errors = append(res.errors, &aiv1.PromptValidationIssue{
			Field:   "fixedInstruction",
			Message: "固定指令超过最大长度",
		})
	}
	if utf8.RuneCountInString(userTpl) > maxUserLen {
		res.errors = append(res.errors, &aiv1.PromptValidationIssue{
			Field:   "userTemplate",
			Message: "用户模板超过最大长度",
		})
	}
	if len(defs) > maxVarCount {
		res.errors = append(res.errors, &aiv1.PromptValidationIssue{
			Field:   "variables",
			Message: "变量数量超过最大限制",
		})
	}

	seenNames := make(map[string]struct{}, len(defs))
	for _, def := range defs {
		name := def.Name
		if !variableNameRegex.MatchString(name) {
			res.errors = append(res.errors, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      "变量名不符合命名规则",
			})
			continue
		}
		if _, dup := seenNames[name]; dup {
			res.errors = append(res.errors, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      "变量定义重复",
			})
			continue
		}
		seenNames[name] = struct{}{}

		if !isSupportedVarType(def.Type) {
			res.errors = append(res.errors, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      "变量类型不合法",
			})
			continue
		}
		if def.Required == nil {
			res.errors = append(res.errors, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      "是否必填不能为空",
			})
		}
		if utf8.RuneCountInString(def.Description) > 500 {
			res.errors = append(res.errors, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      "变量说明长度不能超过500个字符",
			})
		}
		if !isTextVarType(def.Type) && def.MaxLength != nil {
			res.errors = append(res.errors, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      "只有文本变量可以设置最大长度",
			})
		}
		if isTextVarType(def.Type) && def.MaxLength != nil && *def.MaxLength <= 0 {
			res.errors = append(res.errors, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      "最大长度必须大于0",
			})
		}
		if def.DefaultValue != nil {
			if _, errMsg := validateTypedValue(def, def.DefaultValue); errMsg != "" {
				res.errors = append(res.errors, &aiv1.PromptValidationIssue{
					Field:        "variables",
					VariableName: name,
					Message:      "默认值" + errMsg,
				})
			}
		}
		if def.ExampleValue != nil {
			if _, errMsg := validateTypedValue(def, def.ExampleValue); errMsg != "" {
				res.errors = append(res.errors, &aiv1.PromptValidationIssue{
					Field:        "variables",
					VariableName: name,
					Message:      "示例值" + errMsg,
				})
			}
		}

		res.definitions[name] = def
		res.orderedNames = append(res.orderedNames, name)
	}

	pFixed := parseTemplateTokens("fixedInstruction", fixed)
	pUser := parseTemplateTokens("userTemplate", userTpl)
	res.errors = append(res.errors, pFixed.errors...)
	res.errors = append(res.errors, pUser.errors...)

	refSeen := make(map[string]struct{})
	for _, r := range append(pFixed.references, pUser.references...) {
		if _, ok := refSeen[r]; !ok {
			refSeen[r] = struct{}{}
			res.references = append(res.references, r)
		}
	}

	for _, ref := range res.references {
		if _, declared := res.definitions[ref]; !declared {
			issue := &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: ref,
				Message:      "模板引用了未声明变量",
			}
			if strictReferences {
				res.errors = append(res.errors, issue)
			} else {
				res.warnings = append(res.warnings, issue)
			}
		}
	}

	for _, name := range res.orderedNames {
		if _, used := refSeen[name]; !used {
			res.warnings = append(res.warnings, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      "变量已声明但未被模板引用",
			})
		}
	}

	return res
}

func resolvePromptInputValues(res *promptValidationOutcome, inputs map[string]any) {
	if inputs == nil {
		inputs = map[string]any{}
	}

	for _, name := range res.orderedNames {
		def := res.definitions[name]
		val, provided := inputs[name]
		if !provided {
			val = def.DefaultValue
		}
		if val == nil {
			if def.Required != nil && *def.Required {
				res.errors = append(res.errors, &aiv1.PromptValidationIssue{
					Field:        "variables",
					VariableName: name,
					Message:      "必填变量缺失且未配置默认值",
				})
			} else {
				res.resolvedValues[name] = ""
				res.warnings = append(res.warnings, &aiv1.PromptValidationIssue{
					Field:        "variables",
					VariableName: name,
					Message:      "可选变量缺失，已替换为空字符串",
				})
			}
			continue
		}
		formatted, errMsg := validateTypedValue(def, val)
		if errMsg != "" {
			res.errors = append(res.errors, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: name,
				Message:      errMsg,
			})
			continue
		}
		res.resolvedValues[name] = formatted
	}

	for inputKey := range inputs {
		if _, declared := res.definitions[inputKey]; !declared {
			res.warnings = append(res.warnings, &aiv1.PromptValidationIssue{
				Field:        "variables",
				VariableName: inputKey,
				Message:      "提交了未定义变量，已忽略",
			})
		}
	}
}

func validatePromptRender(
	fixed, userTpl string,
	defs []PromptVariableDef,
	inputs map[string]any,
	maxFixedLen, maxUserLen, maxVarCount int,
) *promptValidationOutcome {
	res := validatePromptTemplate(fixed, userTpl, defs, true, maxFixedLen, maxUserLen, maxVarCount)
	resolvePromptInputValues(res, inputs)
	return res
}

type templateSegment struct {
	literal string
	varName string
}

func compileTemplateSegments(tpl string) []templateSegment {
	if tpl == "" {
		return nil
	}
	matches := validTokenRe.FindAllStringSubmatchIndex(tpl, -1)
	if len(matches) == 0 {
		return []templateSegment{{literal: tpl}}
	}
	segments := make([]templateSegment, 0, len(matches)*2+1)
	last := 0
	for _, m := range matches {
		if m[0] > last {
			segments = append(segments, templateSegment{literal: tpl[last:m[0]]})
		}
		segments = append(segments, templateSegment{varName: tpl[m[2]:m[3]]})
		last = m[1]
	}
	if last < len(tpl) {
		segments = append(segments, templateSegment{literal: tpl[last:]})
	}
	return segments
}

func renderCompiledSegments(segments []templateSegment, values map[string]string) string {
	if len(segments) == 0 {
		return ""
	}
	var out strings.Builder
	for _, seg := range segments {
		if seg.varName != "" {
			out.WriteString(values[seg.varName])
		} else {
			out.WriteString(seg.literal)
		}
	}
	return out.String()
}

func clonePromptValidationIssues(issues []*aiv1.PromptValidationIssue) []*aiv1.PromptValidationIssue {
	if len(issues) == 0 {
		return make([]*aiv1.PromptValidationIssue, 0)
	}
	out := make([]*aiv1.PromptValidationIssue, len(issues))
	for i, issue := range issues {
		if issue == nil {
			continue
		}
		out[i] = &aiv1.PromptValidationIssue{
			Field:        issue.GetField(),
			VariableName: issue.GetVariableName(),
			Message:      issue.GetMessage(),
		}
	}
	return out
}

func compilePromptVersion(ver cachedPromptVersion, maxFixedLen, maxUserLen, maxVarCount int) (*compiledPromptVersion, error) {
	defs, err := decodeVariableDefs(ver.VariableSchema)
	if err != nil {
		return nil, err
	}
	outcome := validatePromptTemplate(
		ver.FixedInstruction,
		ver.UserTemplate,
		defs,
		true,
		maxFixedLen,
		maxUserLen,
		maxVarCount,
	)
	return &compiledPromptVersion{
		definitions:      outcome.definitions,
		orderedNames:     outcome.orderedNames,
		references:       outcome.references,
		templateErrors:   outcome.errors,
		templateWarnings: outcome.warnings,
		fixedSegments:    compileTemplateSegments(ver.FixedInstruction),
		userSegments:     compileTemplateSegments(ver.UserTemplate),
	}, nil
}

func renderCompiledPromptVersion(
	compiled *compiledPromptVersion,
	ver cachedPromptVersion,
	inputs map[string]any,
	maxRenderedLen int,
) *aiv1.PromptRenderResponse {
	outcome := &promptValidationOutcome{
		definitions:    compiled.definitions,
		orderedNames:   compiled.orderedNames,
		references:     compiled.references,
		resolvedValues: make(map[string]string, len(compiled.orderedNames)),
		errors:         clonePromptValidationIssues(compiled.templateErrors),
		warnings:       clonePromptValidationIssues(compiled.templateWarnings),
	}
	resolvePromptInputValues(outcome, inputs)
	return buildPromptRenderResponseWithRenderer(
		ver.PromptCode,
		ver.PromptType,
		ver.ID,
		int32(ver.VersionNo),
		ver.ContentHash,
		outcome,
		maxRenderedLen,
		func(values map[string]string) (string, string) {
			return renderCompiledSegments(compiled.fixedSegments, values),
				renderCompiledSegments(compiled.userSegments, values)
		},
	)
}

func replacePromptVariablesLiteral(tpl string, values map[string]string) string {
	return renderCompiledSegments(compileTemplateSegments(tpl), values)
}

func buildPromptRenderResponse(
	code, promptType string,
	versionID int64,
	versionNo int32,
	contentHash string,
	fixed, userTpl string,
	outcome *promptValidationOutcome,
	maxRenderedLen int,
) *aiv1.PromptRenderResponse {
	return buildPromptRenderResponseWithRenderer(
		code,
		promptType,
		versionID,
		versionNo,
		contentHash,
		outcome,
		maxRenderedLen,
		func(values map[string]string) (string, string) {
			return replacePromptVariablesLiteral(fixed, values),
				replacePromptVariablesLiteral(userTpl, values)
		},
	)
}

func buildPromptRenderResponseWithRenderer(
	code, promptType string,
	versionID int64,
	versionNo int32,
	contentHash string,
	outcome *promptValidationOutcome,
	maxRenderedLen int,
	renderFn func(map[string]string) (string, string),
) *aiv1.PromptRenderResponse {
	typeName, _ := promptTypeLabel(promptType)
	resp := &aiv1.PromptRenderResponse{
		Valid:               false,
		PromptCode:          code,
		PromptType:          promptType,
		PromptTypeName:      typeName,
		VersionId:           versionID,
		VersionNo:           versionNo,
		ContentHash:         contentHash,
		ReferencedVariables: append([]string(nil), outcome.references...),
		UnresolvedVariables: make([]string, 0),
		Errors:              append([]*aiv1.PromptValidationIssue(nil), outcome.errors...),
		Warnings:            append([]*aiv1.PromptValidationIssue(nil), outcome.warnings...),
		Messages:            make([]*aiv1.PromptMessage, 0),
	}

	unresolvedSeen := make(map[string]struct{})
	for _, issue := range outcome.errors {
		vn := strings.TrimSpace(issue.GetVariableName())
		if vn != "" {
			if _, ok := unresolvedSeen[vn]; !ok {
				unresolvedSeen[vn] = struct{}{}
				resp.UnresolvedVariables = append(resp.UnresolvedVariables, vn)
			}
		}
	}

	if !outcome.isValid() {
		return resp
	}

	renderedFixed, renderedUser := renderFn(outcome.resolvedValues)
	if utf8.RuneCountInString(renderedFixed)+utf8.RuneCountInString(renderedUser) > maxRenderedLen {
		resp.Errors = append(resp.Errors, &aiv1.PromptValidationIssue{
			Field:   "content",
			Message: "渲染结果超过最大长度",
		})
		return resp
	}

	resp.Valid = true
	resp.FixedInstruction = renderedFixed
	resp.UserMessage = renderedUser
	if strings.TrimSpace(renderedFixed) != "" {
		resp.Messages = append(resp.Messages, &aiv1.PromptMessage{
			Role:    "SYSTEM",
			Content: renderedFixed,
		})
	}
	if strings.TrimSpace(renderedUser) != "" {
		resp.Messages = append(resp.Messages, &aiv1.PromptMessage{
			Role:    "USER",
			Content: renderedUser,
		})
	}
	return resp
}
