// Package cache 提供统一结构化缓存键构造与低基数指标命名空间推导能力。
package cache

import (
	"errors"
	"strings"
	"unicode"
)

// ErrInvalidKeySegment 表示缓存键构造参数包含空段、非法花括号或非法分隔符。
var ErrInvalidKeySegment = errors.New("cache: invalid key segment")

// FormatKey 按统一规范构造带 Redis Cluster HashTag 的缓存键：
// "blade:<service>:<domain>:{<hashTag>}:<key>"。
// 拒绝空段、任意段中出现 '{' 或 '}'，以及 service/domain 中出现 ':' 或空白字符。
func FormatKey(service, domain, hashTag, key string) (string, error) {
	if err := validateServiceOrDomain(service); err != nil {
		return "", err
	}
	if err := validateServiceOrDomain(domain); err != nil {
		return "", err
	}
	if err := validateTagOrKey(hashTag); err != nil {
		return "", err
	}
	if err := validateTagOrKey(key); err != nil {
		return "", err
	}
	return "blade:" + service + ":" + domain + ":{" + hashTag + "}:" + key, nil
}

func validateServiceOrDomain(seg string) error {
	if seg == "" {
		return ErrInvalidKeySegment
	}
	for _, r := range seg {
		if r == ':' || r == '{' || r == '}' || unicode.IsSpace(r) {
			return ErrInvalidKeySegment
		}
	}
	return nil
}

func validateTagOrKey(seg string) error {
	if strings.TrimSpace(seg) == "" {
		return ErrInvalidKeySegment
	}
	if strings.ContainsAny(seg, "{}") {
		return ErrInvalidKeySegment
	}
	return nil
}

func deriveNamespace(namespace, service, domain, prefix string) string {
	if ns := strings.TrimSpace(namespace); ns != "" {
		return normalizeNamespaceParts(ns)
	}
	svc := strings.TrimSpace(service)
	dom := strings.TrimSpace(domain)
	if svc != "" && dom != "" {
		return svc + ":" + dom
	}
	if svc != "" {
		return svc
	}
	if dom != "" {
		return dom
	}
	if p := strings.TrimSpace(prefix); p != "" {
		p = strings.TrimPrefix(p, "blade:")
		if norm := normalizeNamespaceParts(p); norm != "" {
			return norm
		}
	}
	return "unknown"
}

func normalizeNamespaceParts(raw string) string {
	trimmed := strings.Trim(strings.TrimSpace(raw), ":")
	if trimmed == "" {
		return ""
	}
	parts := strings.Split(trimmed, ":")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		seg := strings.TrimSpace(part)
		if seg == "" {
			continue
		}
		if isLikelyDynamicKeySegment(seg) {
			continue
		}
		out = append(out, seg)
	}
	return strings.Join(out, ":")
}

func isLikelyDynamicKeySegment(seg string) bool {
	if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
		return true
	}
	allDigits := true
	for i := 0; i < len(seg); i++ {
		if seg[i] < '0' || seg[i] > '9' {
			allDigits = false
			break
		}
	}
	if allDigits {
		return true
	}
	if len(seg) == 36 && seg[8] == '-' && seg[13] == '-' && seg[18] == '-' && seg[23] == '-' {
		return true
	}
	if len(seg) >= 24 {
		allHex := true
		for i := 0; i < len(seg); i++ {
			ch := seg[i]
			if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F') || ch == '-') {
				allHex = false
				break
			}
		}
		if allHex {
			return true
		}
	}
	return false
}
