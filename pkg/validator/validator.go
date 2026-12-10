// Package validator 提供零外部依赖、基于 Go 标准库反射的结构化参数校验器。
// 支持结构体标签校验（required, min, max, len, email, phone, oneof 等），
// 校验失败时，使用请求语言与字段标签生成 *xerr.CodeError。
package validator

import (
	"context"
	"fmt"
	"net/mail"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/xerr"
)

// phoneRegexp 中国大陆 11 位手机号码正则表达式。
var phoneRegexp = regexp.MustCompile(`^1[3-9]\d{9}$`)

// ValidateStruct 带上下文首参的结构化参数校验函数（符合工程上下文规范）。
// 若校验不通过，返回码值为 xerr.RequestParamError (400) 的 *xerr.CodeError。
func ValidateStruct(ctx context.Context, v any) error {
	messages := &messagesZH
	if i18n.IsEnglish(ctx) {
		messages = &messagesEN
	}
	return messages.validate(v)
}

// Validate 对传入的结构体或结构体指针执行标签规则校验。
// 支持标签格式：`validate:"required,min=3,max=20,len=11,email,phone,oneof=1 2"`，
// 字段显示名称优先读取 `label` 标签，其次读取 `json` 标签，最后回退为结构体字段名。
// 若校验失败，返回 *xerr.CodeError（错误码为 xerr.RequestParamError）。
func Validate(v any) error {
	return ValidateStruct(context.Background(), v)
}

func (m *validationMessages) validate(v any) error {
	if v == nil {
		return xerr.NewCodeError(xerr.RequestParamError, m.emptyInput)
	}

	val := reflect.ValueOf(v)
	for val.Kind() == reflect.Ptr {
		if val.IsNil() {
			return xerr.NewCodeError(xerr.RequestParamError, m.emptyInput)
		}
		val = val.Elem()
	}

	if val.Kind() != reflect.Struct {
		return xerr.NewCodeError(xerr.RequestParamError, m.nonStructInput)
	}

	return m.validateStructValue(val)
}

type parsedRule struct {
	name     string
	param    string
	intVal   int
	i64Val   int64
	u64Val   uint64
	f64Val   float64
	intValid bool
	i64Valid bool
	u64Valid bool
	f64Valid bool
	oneOf    []string
	oneOfStr string
}

type cachedFieldMeta struct {
	index       int
	labelZH     string
	labelEN     string
	hasRequired bool
	rules       []parsedRule
	canNest     bool
}

var structMetaCache sync.Map // map[reflect.Type][]cachedFieldMeta

func getStructFieldMeta(typ reflect.Type) []cachedFieldMeta {
	if cached, ok := structMetaCache.Load(typ); ok {
		return cached.([]cachedFieldMeta)
	}

	numField := typ.NumField()
	fields := make([]cachedFieldMeta, 0, numField)
	for i := 0; i < numField; i++ {
		fieldType := typ.Field(i)
		if fieldType.PkgPath != "" {
			continue
		}
		tag := strings.TrimSpace(fieldType.Tag.Get("validate"))
		if tag == "-" {
			continue
		}

		var jsonLabel string
		if jsonTag := strings.TrimSpace(fieldType.Tag.Get("json")); jsonTag != "" {
			name, _, _ := strings.Cut(jsonTag, ",")
			name = strings.TrimSpace(name)
			if name != "" && name != "-" {
				jsonLabel = name
			}
		}
		fallbackLabel := jsonLabel
		if fallbackLabel == "" {
			fallbackLabel = fieldType.Name
		}
		labelZH := strings.TrimSpace(fieldType.Tag.Get("label"))
		if labelZH == "" {
			labelZH = fallbackLabel
		}
		labelEN := strings.TrimSpace(fieldType.Tag.Get("label_en"))
		if labelEN == "" {
			labelEN = fallbackLabel
		}

		var hasRequired bool
		var rules []parsedRule
		if tag != "" {
			rawRules := strings.Split(tag, ",")
			rules = make([]parsedRule, 0, len(rawRules))
			for _, rawRule := range rawRules {
				rule := strings.TrimSpace(rawRule)
				if rule == "" {
					continue
				}
				if rule == "required" {
					hasRequired = true
					continue
				}
				name, param, _ := strings.Cut(rule, "=")
				name = strings.TrimSpace(name)
				param = strings.TrimSpace(param)
				pr := parsedRule{
					name:  name,
					param: param,
				}
				switch name {
				case "min", "max":
					if iv, err := strconv.Atoi(param); err == nil {
						pr.intVal = iv
						pr.intValid = true
					}
					if i64, err := strconv.ParseInt(param, 10, 64); err == nil {
						pr.i64Val = i64
						pr.i64Valid = true
					}
					if u64, err := strconv.ParseUint(param, 10, 64); err == nil {
						pr.u64Val = u64
						pr.u64Valid = true
					}
					if f64, err := strconv.ParseFloat(param, 64); err == nil {
						pr.f64Val = f64
						pr.f64Valid = true
					}
				case "len":
					if iv, err := strconv.Atoi(param); err == nil {
						pr.intVal = iv
						pr.intValid = true
					}
				case "oneof":
					pr.oneOf = strings.Fields(param)
					if len(pr.oneOf) > 0 {
						pr.oneOfStr = strings.Join(pr.oneOf, " ")
					}
				}
				rules = append(rules, pr)
			}
		}

		k := fieldType.Type.Kind()
		canNest := k == reflect.Struct || k == reflect.Ptr || k == reflect.Slice || k == reflect.Array
		if !hasRequired && len(rules) == 0 && !canNest {
			continue
		}

		fields = append(fields, cachedFieldMeta{
			index:       i,
			labelZH:     labelZH,
			labelEN:     labelEN,
			hasRequired: hasRequired,
			rules:       rules,
			canNest:     canNest,
		})
	}

	actual, _ := structMetaCache.LoadOrStore(typ, fields)
	return actual.([]cachedFieldMeta)
}

// validateStructValue 递归校验结构体各个导出字段。
func (m *validationMessages) validateStructValue(val reflect.Value) error {
	fields := getStructFieldMeta(val.Type())
	useEN := m.labelTag == "label_en"

	for i := range fields {
		fm := &fields[i]
		fieldVal := val.Field(fm.index)

		if fm.hasRequired || len(fm.rules) > 0 {
			label := fm.labelZH
			if useEN {
				label = fm.labelEN
			}
			if err := m.validateFieldMeta(fieldVal, label, fm); err != nil {
				return err
			}
		}

		if fm.canNest {
			if err := m.validateNested(fieldVal); err != nil {
				return err
			}
		}
	}

	return nil
}

func (m *validationMessages) validateFieldMeta(fieldVal reflect.Value, label string, fm *cachedFieldMeta) error {
	isNilPtr := false
	v := fieldVal
	for v.Kind() == reflect.Ptr {
		if v.IsNil() {
			isNilPtr = true
			break
		}
		v = v.Elem()
	}

	if isNilPtr || isEmptyValue(v) {
		if fm.hasRequired {
			return m.fieldError(m.required, label)
		}
		return nil
	}

	for i := range fm.rules {
		if err := m.applyParsedRule(v, label, &fm.rules[i]); err != nil {
			return err
		}
	}

	return nil
}

// validateNested 对嵌套结构体、结构体指针及结构体切片进行递归校验。
func (m *validationMessages) validateNested(fieldVal reflect.Value) error {
	v := fieldVal
	for v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}

	switch v.Kind() {
	case reflect.Struct:
		return m.validateStructValue(v)
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			elem := v.Index(i)
			for elem.Kind() == reflect.Ptr {
				if elem.IsNil() {
					break
				}
				elem = elem.Elem()
			}
			if elem.IsValid() && elem.Kind() == reflect.Struct {
				if err := m.validateStructValue(elem); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// applyParsedRule 对非空字段执行预解析后的单条校验规则。
func (m *validationMessages) applyParsedRule(v reflect.Value, label string, rule *parsedRule) error {
	switch rule.name {
	case "min":
		return m.checkMinParsed(v, label, rule)
	case "max":
		return m.checkMaxParsed(v, label, rule)
	case "len":
		return m.checkLenParsed(v, label, rule)
	case "email":
		return m.checkEmail(v, label)
	case "phone":
		return m.checkPhone(v, label)
	case "oneof":
		return m.checkOneOfParsed(v, label, rule)
	default:
		return nil
	}
}

func (m *validationMessages) checkMinParsed(v reflect.Value, label string, rule *parsedRule) error {
	switch v.Kind() {
	case reflect.String:
		if !rule.intValid {
			return m.fieldError(m.invalidRule, label)
		}
		if utf8.RuneCountInString(v.String()) < rule.intVal {
			return m.fieldError(m.minLength, label, rule.intVal)
		}
	case reflect.Slice, reflect.Array, reflect.Map:
		if !rule.intValid {
			return m.fieldError(m.invalidRule, label)
		}
		if v.Len() < rule.intVal {
			return m.fieldError(m.minItems, label, rule.intVal)
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if !rule.i64Valid {
			return m.fieldError(m.invalidRule, label)
		}
		if v.Int() < rule.i64Val {
			return m.fieldError(m.minValue, label, rule.i64Val)
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if !rule.u64Valid {
			return m.fieldError(m.invalidRule, label)
		}
		if v.Uint() < rule.u64Val {
			return m.fieldError(m.minValue, label, rule.u64Val)
		}
	case reflect.Float32, reflect.Float64:
		if !rule.f64Valid {
			return m.fieldError(m.invalidRule, label)
		}
		if v.Float() < rule.f64Val {
			return m.fieldError(m.minValue, label, rule.param)
		}
	}
	return nil
}

func (m *validationMessages) checkMaxParsed(v reflect.Value, label string, rule *parsedRule) error {
	switch v.Kind() {
	case reflect.String:
		if !rule.intValid {
			return m.fieldError(m.invalidRule, label)
		}
		if utf8.RuneCountInString(v.String()) > rule.intVal {
			return m.fieldError(m.maxLength, label, rule.intVal)
		}
	case reflect.Slice, reflect.Array, reflect.Map:
		if !rule.intValid {
			return m.fieldError(m.invalidRule, label)
		}
		if v.Len() > rule.intVal {
			return m.fieldError(m.maxItems, label, rule.intVal)
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if !rule.i64Valid {
			return m.fieldError(m.invalidRule, label)
		}
		if v.Int() > rule.i64Val {
			return m.fieldError(m.maxValue, label, rule.i64Val)
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if !rule.u64Valid {
			return m.fieldError(m.invalidRule, label)
		}
		if v.Uint() > rule.u64Val {
			return m.fieldError(m.maxValue, label, rule.u64Val)
		}
	case reflect.Float32, reflect.Float64:
		if !rule.f64Valid {
			return m.fieldError(m.invalidRule, label)
		}
		if v.Float() > rule.f64Val {
			return m.fieldError(m.maxValue, label, rule.param)
		}
	}
	return nil
}

func (m *validationMessages) checkLenParsed(v reflect.Value, label string, rule *parsedRule) error {
	if !rule.intValid {
		return m.fieldError(m.invalidRule, label)
	}
	switch v.Kind() {
	case reflect.String:
		if utf8.RuneCountInString(v.String()) != rule.intVal {
			return m.fieldError(m.exactLength, label, rule.intVal)
		}
	case reflect.Slice, reflect.Array, reflect.Map:
		if v.Len() != rule.intVal {
			return m.fieldError(m.exactItems, label, rule.intVal)
		}
	}
	return nil
}

func (m *validationMessages) checkOneOfParsed(v reflect.Value, label string, rule *parsedRule) error {
	if len(rule.oneOf) == 0 {
		return nil
	}

	var current string
	switch v.Kind() {
	case reflect.String:
		current = v.String()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		current = strconv.FormatInt(v.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		current = strconv.FormatUint(v.Uint(), 10)
	case reflect.Float32, reflect.Float64:
		current = strconv.FormatFloat(v.Float(), 'f', -1, 64)
	default:
		current = fmt.Sprintf("%v", v.Interface())
	}

	for _, opt := range rule.oneOf {
		if current == opt {
			return nil
		}
	}

	return m.fieldError(m.allowedValues, label, rule.oneOfStr)
}

// isEmptyValue 判断字段值是否为空（零值）。
func isEmptyValue(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	switch v.Kind() {
	case reflect.String:
		return strings.TrimSpace(v.String()) == ""
	case reflect.Slice, reflect.Map, reflect.Array:
		return v.Len() == 0
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return v.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return v.Float() == 0
	case reflect.Interface, reflect.Ptr:
		return v.IsNil()
	}
	return false
}

func (m *validationMessages) checkEmail(v reflect.Value, label string) error {
	if v.Kind() != reflect.String {
		return nil
	}
	str := strings.TrimSpace(v.String())
	addr, err := mail.ParseAddress(str)
	if err != nil || addr.Address != str || !strings.Contains(addr.Address, "@") {
		return m.fieldError(m.invalidFormat, label)
	}
	return nil
}

func (m *validationMessages) checkPhone(v reflect.Value, label string) error {
	if v.Kind() != reflect.String {
		return nil
	}
	if !phoneRegexp.MatchString(strings.TrimSpace(v.String())) {
		return m.fieldError(m.invalidFormat, label)
	}
	return nil
}
