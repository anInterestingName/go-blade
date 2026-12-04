// Package i18n 验证语言归一化、协商和上下文传递。
package i18n

import "testing"

// TestNormalizeLocale 验证常用标签变体及非法输入的处理。
func TestNormalizeLocale(t *testing.T) {
	for raw, want := range map[string]string{
		"": DefaultLocale, "fr-FR": DefaultLocale, "en--US": DefaultLocale,
		"en-?": DefaultLocale, "enochian": DefaultLocale,
		"ZH_cn": LocaleZH, " zh ": LocaleZH, "zh-Hant-TW": LocaleZH,
		" EN_gb ": LocaleEN, "en": LocaleEN, "en-us": LocaleEN,
	} {
		if got := NormalizeLocale(raw); got != want {
			t.Errorf("NormalizeLocale(%q) = %q, want %q", raw, got, want)
		}
	}
}

// TestParseAcceptLanguage 验证权重优先级、同权重顺序和回退。
func TestParseAcceptLanguage(t *testing.T) {
	for _, tc := range []struct{ header, want string }{
		{"en-US,en;q=0.9,zh-CN;q=0.8", LocaleEN},
		{"en;q=0.2, zh-CN;q=0.9", LocaleZH},
		{"zh-cn;q=0.4, EN-GB; Q = 0.8", LocaleEN},
		{"en;q=0.8,zh;q=0.8", LocaleEN},
		{"zh,en", LocaleZH},
		{"fr, zh;q=0, en;q=0.5", LocaleEN},
		{"fr, *, en;q=0.5", LocaleEN},
		{"en;q=0", LocaleZH},
		{"en;q=1.001, en;q=NaN, en;q=1e0, en;q=0.9999, en;foo=1", LocaleZH},
		{"en;q=0.9;q=0.8, zh;q=0.1", LocaleZH},
		{"en--US, ja, *", LocaleZH},
		{"", LocaleZH},
	} {
		if got := ParseAcceptLanguage(tc.header); got != tc.want {
			t.Errorf("ParseAcceptLanguage(%q) = %q, want %q", tc.header, got, tc.want)
		}
	}
}

// TestLocaleContext 验证语言的写入、继承和默认行为。
func TestLocaleContext(t *testing.T) {
	ctx := t.Context()
	english := WithLocale(ctx, "EN_gb")
	if FromLocale(ctx) != LocaleZH || IsEnglish(ctx) || FromLocale(english) != LocaleEN || !IsEnglish(english) {
		t.Fatal("unexpected context locales")
	}
	if got := FromLocale(WithLocale(english, "invalid")); got != LocaleZH {
		t.Errorf("invalid locale = %q, want %q", got, LocaleZH)
	}
}
