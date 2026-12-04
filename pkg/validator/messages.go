// Package validator 定义参数校验使用的中英文文案。
package validator

import (
	"fmt"

	"github.com/go-blade/pkg/xerr"
)

type validationMessages struct {
	labelTag       string
	emptyInput     string
	nonStructInput string
	required       string
	invalidRule    string
	invalidFormat  string
	minLength      string
	maxLength      string
	exactLength    string
	minItems       string
	maxItems       string
	exactItems     string
	minValue       string
	maxValue       string
	allowedValues  string
}

var messagesZH = validationMessages{
	labelTag:       "label",
	emptyInput:     "请求参数不能为空",
	nonStructInput: "请求参数必须为结构体",
	required:       "%s不能为空",
	invalidRule:    "%s校验规则配置错误",
	invalidFormat:  "%s格式不正确",
	minLength:      "%s长度不能少于 %d 个字符",
	maxLength:      "%s长度不能超过 %d 个字符",
	exactLength:    "%s长度必须为 %d 个字符",
	minItems:       "%s元素数量不能少于 %d 个",
	maxItems:       "%s元素数量不能超过 %d 个",
	exactItems:     "%s元素数量必须为 %d 个",
	minValue:       "%s不能小于 %v",
	maxValue:       "%s不能大于 %v",
	allowedValues:  "%s必须是 [%s] 中的一个",
}

var messagesEN = validationMessages{
	labelTag:       "label_en",
	emptyInput:     "Request parameters are required",
	nonStructInput: "Request parameters must be a struct",
	required:       "%s is required",
	invalidRule:    "The validation rule for %s is misconfigured",
	invalidFormat:  "%s has an invalid format",
	minLength:      "%s must be at least %d characters long",
	maxLength:      "%s must be at most %d characters long",
	exactLength:    "%s must be exactly %d characters long",
	minItems:       "%s must contain at least %d items",
	maxItems:       "%s must contain at most %d items",
	exactItems:     "%s must contain exactly %d items",
	minValue:       "%s must be at least %v",
	maxValue:       "%s must be at most %v",
	allowedValues:  "%s must be one of [%s]",
}

func (m *validationMessages) fieldError(template string, args ...any) error {
	return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(template, args...))
}
