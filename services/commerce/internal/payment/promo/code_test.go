package promo

import (
	"strings"
	"testing"
)

func TestCodeAlphabetExcludesAmbiguousChars(t *testing.T) {
	if len(CodeAlphabet) != 30 {
		t.Fatalf("unexpected alphabet length: got %d want 30", len(CodeAlphabet))
	}
	seen := make(map[rune]bool, len(CodeAlphabet))
	for _, r := range CodeAlphabet {
		if seen[r] {
			t.Fatalf("duplicate alphabet char %q", r)
		}
		seen[r] = true
	}
	for _, forbidden := range "0O1ILU" {
		if strings.ContainsRune(CodeAlphabet, forbidden) {
			t.Fatalf("alphabet must not contain ambiguous char %q", forbidden)
		}
	}
}

func TestNormalizeCode(t *testing.T) {
	validCases := []struct {
		in   string
		want string
	}{
		{"vip2026", "VIP2026"},
		{"  vip-2026  ", "VIP2026"},
		{"ab cd-ef 12", "ABCDEF12"},
		{"ABCD", "ABCD"},
		{strings.Repeat("a", 32), strings.Repeat("A", 32)},
	}
	for _, tc := range validCases {
		got, err := NormalizeCode(tc.in)
		if err != nil {
			t.Fatalf("NormalizeCode(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("NormalizeCode(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalidCases := []string{
		"",
		"   ",
		"---",
		"ABC",                   // 3 chars < 4
		"A-B-C",                 // normalized len 3 < 4
		strings.Repeat("A", 33), // > 32
		"VIP_2026",              // underscore rejected
		"VIP@2026",              // symbol rejected
		"优惠码2026",               // non-ASCII rejected
		"VIP\n2026",             // control char rejected
		"VIP\t2026",             // tab rejected
	}
	for _, raw := range invalidCases {
		if got, err := NormalizeCode(raw); err == nil {
			t.Fatalf("NormalizeCode(%q) expected error, got %q", raw, got)
		}
	}
}

func TestNormalizeCustomCodeDisplay(t *testing.T) {
	norm, disp, err := NormalizeCustomCodeDisplay(" vip-2026-go ")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if norm != "VIP2026GO" || disp != "VIP-2026-GO" {
		t.Fatalf("got (%q, %q), want (VIP2026GO, VIP-2026-GO)", norm, disp)
	}

	for _, bad := range []string{
		"",
		"VIP 2026",
		"-VIP2026",
		"VIP2026-",
		"VIP--2026",
		"VIP_2026",
		"ABC",
		strings.Repeat("A", 33),
		strings.Repeat("A-", 20) + "B", // > 40 display len
	} {
		if n, d, err := NormalizeCustomCodeDisplay(bad); err == nil {
			t.Fatalf("NormalizeCustomCodeDisplay(%q) expected error, got (%q, %q)", bad, n, d)
		}
	}
}

func TestValidateCodePrefixAndFormatDisplay(t *testing.T) {
	if got, err := ValidateCodePrefix(""); err != nil || got != "" {
		t.Fatalf("empty prefix failed: got %q err %v", got, err)
	}
	if got, err := ValidateCodePrefix("  vip26- "); err != nil || got != "VIP26-" {
		t.Fatalf("prefix normalization failed: got %q err %v", got, err)
	}
	for _, bad := range []string{"-", "VIP-26", "VIP_26", "VIP 26", strings.Repeat("A", 13)} {
		if got, err := ValidateCodePrefix(bad); err == nil {
			t.Fatalf("ValidateCodePrefix(%q) expected error, got %q", bad, got)
		}
	}

	if got := FormatCodeDisplay("VIP-", "2345ABCDEFGH"); got != "VIP-2345-ABCD-EFGH" {
		t.Fatalf("FormatCodeDisplay = %q, want VIP-2345-ABCD-EFGH", got)
	}
	if got := FormatCodeDisplay("", "2345ABCDEFGH"); got != "2345-ABCD-EFGH" {
		t.Fatalf("FormatCodeDisplay without prefix = %q, want 2345-ABCD-EFGH", got)
	}
}

func TestGenerateCode(t *testing.T) {
	seen := make(map[string]struct{}, 500)
	for i := 0; i < 500; i++ {
		norm, disp, err := GenerateCode("SALE26-", 0)
		if err != nil {
			t.Fatalf("GenerateCode failed: %v", err)
		}
		if !strings.HasPrefix(disp, "SALE26-") {
			t.Fatalf("display missing prefix: %q", disp)
		}
		if len(disp) > MaxDisplayCodeLen || len(norm) != 6+DefaultCodeBodyLen {
			t.Fatalf("unexpected generated lengths: norm=%q disp=%q", norm, disp)
		}
		body := norm[6:]
		for _, r := range body {
			if !strings.ContainsRune(CodeAlphabet, r) {
				t.Fatalf("generated body char %q outside Crockford Base32 alphabet", r)
			}
		}
		reNorm, err := NormalizeCode(disp)
		if err != nil || reNorm != norm {
			t.Fatalf("NormalizeCode(%q) = (%q, %v), want %q", disp, reNorm, err, norm)
		}
		if _, dup := seen[norm]; dup {
			t.Fatalf("unexpected collision on %q", norm)
		}
		seen[norm] = struct{}{}
	}

	// 验证总长度越界拦截（12 位前缀 + 21 位主体 -> norm 33 > 32；或展示长度 > 40）。
	if _, _, err := GenerateCode(strings.Repeat("A", 12), 21); err == nil {
		t.Fatal("expected length overflow error for norm > 32")
	}
	if _, _, err := GenerateCode(strings.Repeat("A", 12), 20); err != nil {
		// 12 + 1 + 20 + 4 = 37 <= 40, norm = 32 <= 32 -> 应允许
		t.Fatalf("expected boundary 12+20 to succeed, got %v", err)
	}
	if _, _, err := GenerateCode("", 3); err == nil {
		t.Fatal("expected min length error for norm < 4")
	}
}
