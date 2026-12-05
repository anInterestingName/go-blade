// Package promocode 提供基于 Crockford Base32 去混淆字符集的优惠码生成、规范化与展示格式化工具。
package promocode

import (
	"crypto/rand"
	"errors"
	"strings"
)

const (
	// Alphabet 为 Crockford Base32 去混淆字母数字集（剔除 0/O/1/I/L/U）。
	Alphabet = "23456789ABCDEFGHJKMNPQRSTVWXYZ"
	// MinNormalizedLen 是规范化优惠码允许的最小长度。
	MinNormalizedLen = 4
	// MaxNormalizedLen 是规范化优惠码允许的最大长度。
	MaxNormalizedLen = 32
	// MaxDisplayLen 是带前缀与分组横杠展示码允许的最大长度。
	MaxDisplayLen = 40
	// MaxPrefixBodyLen 是可选前缀主体（不含末尾 "-"）的最大长度。
	MaxPrefixBodyLen = 12
	// DefaultBodyLen 是批量随机生成时默认随机主体字符数（3 组 × 4 位，熵约 58.9 bit）。
	DefaultBodyLen = 12
	// DefaultGroupSize 是展示格式化时每组字符数。
	DefaultGroupSize = 4
)

var (
	// ErrInvalidCode 表示优惠码格式、字符集或长度不合法。
	ErrInvalidCode = errors.New("promocode: invalid promo code")
	// ErrInvalidPrefix 表示优惠码前缀格式或长度不合法。
	ErrInvalidPrefix = errors.New("promocode: invalid promo code prefix")
	// ErrInvalidLength 表示生成的优惠码总长度或展示长度超出边界。
	ErrInvalidLength = errors.New("promocode: invalid promo code length")
)

// Normalize 规范化用户输入的优惠码：去除首尾空白、内部空格与 "-"，转为 ASCII 大写，并校验长度 4~32 且仅含 A-Z0-9。
func Normalize(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", ErrInvalidCode
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		switch {
		case c == ' ' || c == '-':
			continue
		case c >= '0' && c <= '9':
			b.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			b.WriteByte(c)
		case c >= 'a' && c <= 'z':
			b.WriteByte(c - ('a' - 'A'))
		default:
			return "", ErrInvalidCode
		}
	}
	out := b.String()
	if len(out) < MinNormalizedLen || len(out) > MaxNormalizedLen {
		return "", ErrInvalidCode
	}
	return out, nil
}

// NormalizeCustomDisplay 校验并规范化运营手动指定的单个优惠码，返回规范码与大写展示码。
// 禁止包含空白字符、连续横杠、首尾横杠或非 ASCII 字母数字/横杠字符。
func NormalizeCustomDisplay(raw string) (normalized, display string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > MaxDisplayLen {
		return "", "", ErrInvalidCode
	}
	var disp strings.Builder
	var norm strings.Builder
	disp.Grow(len(trimmed))
	norm.Grow(len(trimmed))
	prevDash := false
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		switch {
		case c == '-':
			if i == 0 || i == len(trimmed)-1 || prevDash {
				return "", "", ErrInvalidCode
			}
			prevDash = true
			disp.WriteByte('-')
		case c >= '0' && c <= '9':
			prevDash = false
			disp.WriteByte(c)
			norm.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			prevDash = false
			disp.WriteByte(c)
			norm.WriteByte(c)
		case c >= 'a' && c <= 'z':
			prevDash = false
			u := c - ('a' - 'A')
			disp.WriteByte(u)
			norm.WriteByte(u)
		default:
			return "", "", ErrInvalidCode
		}
	}
	normalized = norm.String()
	display = disp.String()
	if len(normalized) < MinNormalizedLen || len(normalized) > MaxNormalizedLen || len(display) > MaxDisplayLen {
		return "", "", ErrInvalidCode
	}
	return normalized, display, nil
}

// ValidatePrefix 校验并规范化可选发码前缀（空串或 1~12 位 ASCII [A-Z0-9]，末尾允许可选 "-"）。
func ValidatePrefix(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	hasTrailingDash := strings.HasSuffix(trimmed, "-")
	core := trimmed
	if hasTrailingDash {
		core = trimmed[:len(trimmed)-1]
	}
	if len(core) == 0 || len(core) > MaxPrefixBodyLen {
		return "", ErrInvalidPrefix
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(core); i++ {
		c := core[i]
		switch {
		case c >= '0' && c <= '9', c >= 'A' && c <= 'Z':
			b.WriteByte(c)
		case c >= 'a' && c <= 'z':
			b.WriteByte(c - ('a' - 'A'))
		default:
			return "", ErrInvalidPrefix
		}
	}
	if hasTrailingDash {
		b.WriteByte('-')
	}
	return b.String(), nil
}

// FormatDisplay 将可选前缀与规范随机主体拼接为按 4 位分组的展示码（例如 VIP-ABCD-EFGH-2345）。
func FormatDisplay(prefix, body string) string {
	cleanPrefix := strings.TrimSuffix(strings.ToUpper(strings.TrimSpace(prefix)), "-")
	cleanBody := strings.ToUpper(strings.TrimSpace(body))
	var b strings.Builder
	if cleanPrefix != "" {
		b.WriteString(cleanPrefix)
		if cleanBody != "" {
			b.WriteByte('-')
		}
	}
	for i := 0; i < len(cleanBody); i++ {
		if i > 0 && i%DefaultGroupSize == 0 {
			b.WriteByte('-')
		}
		b.WriteByte(cleanBody[i])
	}
	return b.String()
}

// Generate 使用 crypto/rand 生成单个去混淆随机优惠码，返回规范化码与展示码。
// bodyLen <= 0 时默认使用 DefaultBodyLen（12 位）。
func Generate(prefix string, bodyLen int) (normalized, display string, err error) {
	canonicalPrefix, err := ValidatePrefix(prefix)
	if err != nil {
		return "", "", err
	}
	if bodyLen <= 0 {
		bodyLen = DefaultBodyLen
	}
	prefixCore := strings.TrimSuffix(canonicalPrefix, "-")
	totalNormLen := len(prefixCore) + bodyLen
	if totalNormLen < MinNormalizedLen || totalNormLen > MaxNormalizedLen {
		return "", "", ErrInvalidLength
	}
	body, err := randomBody(bodyLen)
	if err != nil {
		return "", "", err
	}
	display = FormatDisplay(canonicalPrefix, body)
	if len(display) > MaxDisplayLen {
		return "", "", ErrInvalidLength
	}
	return prefixCore + body, display, nil
}

func randomBody(length int) (string, error) {
	const alphabetLen = len(Alphabet)
	const maxUnbiased = byte(256 - (256 % alphabetLen))

	out := make([]byte, 0, length)
	buf := make([]byte, length*2)
	for len(out) < length {
		if _, err := rand.Read(buf); err != nil {
			return "", err
		}
		for _, b := range buf {
			if b >= maxUnbiased {
				continue
			}
			out = append(out, Alphabet[int(b)%alphabetLen])
			if len(out) == length {
				break
			}
		}
	}
	return string(out), nil
}
