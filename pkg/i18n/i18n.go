// Package i18n 提供中英文语言协商与请求上下文读写。
package i18n

import (
	"context"
	"strconv"
	"strings"
)

const (
	// LocaleZH 表示简体中文。
	LocaleZH = "zh-CN"
	// LocaleEN 表示美式英语。
	LocaleEN = "en-US"
	// DefaultLocale 是未指定或无法识别语言时使用的默认语言。
	DefaultLocale = LocaleZH
)

type localeKey struct{}

// NormalizeLocale 将支持的中英文标签归一化，无法识别时返回默认语言。
func NormalizeLocale(raw string) string {
	if raw == LocaleZH || raw == LocaleEN {
		return raw
	}
	if locale := supportedLocale(raw); locale != "" {
		return locale
	}
	return DefaultLocale
}

// ParseAcceptLanguage 选择权重最高的受支持语言，同权重按头部顺序选择。
func ParseAcceptLanguage(header string) string {
	locale, highest := DefaultLocale, 0.0
	for item := range strings.SplitSeq(header, ",") {
		tag, parameter, weighted := strings.Cut(item, ";")
		candidate := supportedLocale(tag)
		if candidate == "" {
			continue
		}
		weight := 1.0
		if weighted {
			weight = languageWeight(parameter)
		}
		if weight > highest {
			locale, highest = candidate, weight
		}
	}
	return locale
}

func supportedLocale(raw string) string {
	tag := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(raw), "_", "-"))
	primary, subtags, hasSubtags := strings.Cut(tag, "-")
	if primary != "zh" && primary != "en" {
		return ""
	}
	if hasSubtags {
		for subtag := range strings.SplitSeq(subtags, "-") {
			if len(subtag) == 0 || len(subtag) > 8 || strings.ContainsFunc(subtag, func(r rune) bool {
				return (r < 'a' || r > 'z') && (r < '0' || r > '9')
			}) {
				return ""
			}
		}
	}
	if primary == "en" {
		return LocaleEN
	}
	return LocaleZH
}

func languageWeight(parameter string) float64 {
	key, value, ok := strings.Cut(parameter, "=")
	if !ok || !strings.EqualFold(strings.TrimSpace(key), "q") {
		return 0
	}
	value = strings.TrimSpace(value)
	whole, fraction, _ := strings.Cut(value, ".")
	if (whole != "0" && whole != "1") || len(fraction) > 3 || strings.ContainsFunc(fraction, func(r rune) bool {
		return r < '0' || r > '9'
	}) {
		return 0
	}
	weight, err := strconv.ParseFloat(value, 64)
	if err != nil || weight > 1 {
		return 0
	}
	return weight
}

// WithLocale 将归一化后的语言写入请求上下文。
func WithLocale(ctx context.Context, locale string) context.Context {
	return context.WithValue(ctx, localeKey{}, NormalizeLocale(locale))
}

// FromLocale 读取请求上下文的语言，未设置时返回默认语言。
func FromLocale(ctx context.Context) string {
	if locale, ok := ctx.Value(localeKey{}).(string); ok {
		return locale
	}
	return DefaultLocale
}

// IsEnglish 报告请求上下文是否使用英文。
func IsEnglish(ctx context.Context) bool {
	return FromLocale(ctx) == LocaleEN
}

// Text 选择请求语言对应的中英文文案。
func Text(ctx context.Context, chinese, english string) string {
	if IsEnglish(ctx) {
		return english
	}
	return chinese
}
