package promo

import (
	"crypto/rand"
	"errors"
	"strings"
)

const (
	// CodeAlphabet 为 Crockford Base32 去混淆字母数字集（剔除 0/O/1/I/L/U）。
	CodeAlphabet = "23456789ABCDEFGHJKMNPQRSTVWXYZ"
	// MinNormalizedCodeLen 是规范化优惠码允许的最小长度。
	MinNormalizedCodeLen = 4
	// MaxNormalizedCodeLen 是规范化优惠码允许的最大长度。
	MaxNormalizedCodeLen = 32
	// MaxDisplayCodeLen 是带前缀与分组横杠展示码允许的最大长度。
	MaxDisplayCodeLen = 40
	// MaxCodePrefixBodyLen 是可选前缀主体（不含末尾 "-"）的最大长度。
	MaxCodePrefixBodyLen = 12
	// DefaultCodeBodyLen 是批量随机生成时默认随机主体字符数（3 组 × 4 位，熵约 58.9 bit）。
	DefaultCodeBodyLen = 12
	// DefaultCodeGroupSize 是展示格式化时每组字符数。
	DefaultCodeGroupSize = 4
)

var (
	// ErrInvalidCode 表示优惠码格式、字符集或长度不合法。
	ErrInvalidCode = errors.New("promo: invalid promo code")
	// ErrInvalidCodePrefix 表示优惠码前缀格式或长度不合法。
	ErrInvalidCodePrefix = errors.New("promo: invalid promo code prefix")
	// ErrInvalidCodeLength 表示生成的优惠码总长度或展示长度超出边界。
	ErrInvalidCodeLength = errors.New("promo: invalid promo code length")
)

// NormalizeCode 规范化用户输入的优惠码：去除首尾空白、内部空格与 "-"，转为 ASCII 大写，并校验长度 4~32 且仅含 A-Z0-9。
func NormalizeCode(raw string) (string, error) {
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
	if len(out) < MinNormalizedCodeLen || len(out) > MaxNormalizedCodeLen {
		return "", ErrInvalidCode
	}
	return out, nil
}

// NormalizeCustomCodeDisplay 校验并规范化运营手动指定的单个优惠码，返回规范码与大写展示码。
// 禁止包含空白字符、连续横杠、首尾横杠或非 ASCII 字母数字/横杠字符。
func NormalizeCustomCodeDisplay(raw string) (normalized, display string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > MaxDisplayCodeLen {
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
	if len(normalized) < MinNormalizedCodeLen || len(normalized) > MaxNormalizedCodeLen || len(display) > MaxDisplayCodeLen {
		return "", "", ErrInvalidCode
	}
	return normalized, display, nil
}

// ValidateCodePrefix 校验并规范化可选发码前缀（空串或 1~12 位 ASCII [A-Z0-9]，末尾允许可选 "-"）。
func ValidateCodePrefix(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	hasTrailingDash := strings.HasSuffix(trimmed, "-")
	core := trimmed
	if hasTrailingDash {
		core = trimmed[:len(trimmed)-1]
	}
	if len(core) == 0 || len(core) > MaxCodePrefixBodyLen {
		return "", ErrInvalidCodePrefix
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
			return "", ErrInvalidCodePrefix
		}
	}
	if hasTrailingDash {
		b.WriteByte('-')
	}
	return b.String(), nil
}

// FormatCodeDisplay 将可选前缀与规范随机主体拼接为按 4 位分组的展示码（例如 VIP-ABCD-EFGH-2345）。
func FormatCodeDisplay(prefix, body string) string {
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
		if i > 0 && i%DefaultCodeGroupSize == 0 {
			b.WriteByte('-')
		}
		b.WriteByte(cleanBody[i])
	}
	return b.String()
}

// GenerateCode 使用 crypto/rand 生成单个去混淆随机优惠码，返回规范化码与展示码。
// bodyLen <= 0 时默认使用 DefaultCodeBodyLen（12 位）。
func GenerateCode(prefix string, bodyLen int) (normalized, display string, err error) {
	canonicalPrefix, err := ValidateCodePrefix(prefix)
	if err != nil {
		return "", "", err
	}
	if bodyLen <= 0 {
		bodyLen = DefaultCodeBodyLen
	}
	prefixCore := strings.TrimSuffix(canonicalPrefix, "-")
	totalNormLen := len(prefixCore) + bodyLen
	if totalNormLen < MinNormalizedCodeLen || totalNormLen > MaxNormalizedCodeLen {
		return "", "", ErrInvalidCodeLength
	}
	body, err := randomCodeBody(bodyLen)
	if err != nil {
		return "", "", err
	}
	display = FormatCodeDisplay(canonicalPrefix, body)
	if len(display) > MaxDisplayCodeLen {
		return "", "", ErrInvalidCodeLength
	}
	return prefixCore + body, display, nil
}

func randomCodeBody(length int) (string, error) {
	const alphabetLen = len(CodeAlphabet)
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
			out = append(out, CodeAlphabet[int(b)%alphabetLen])
			if len(out) == length {
				break
			}
		}
	}
	return string(out), nil
}
