// Package reconciliation 为只读核对提供绑定窗口与主体的稳定根对象游标。
package reconciliation

import (
	"encoding/base64"
	"github.com/go-blade/services/commerce/internal/domain"
	"strconv"
	"strings"
)

func encodeCursor(phase string, last int64, binding string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(phase + "|" + strconv.FormatInt(last, 10) + "|" + binding))
}

func decodeCursor(raw, binding string) (string, int64, error) {
	if raw == "" {
		return "a", 0, nil
	}
	if len(raw) > 200 {
		return "", 0, domain.Invalid()
	}
	b, e := base64.RawURLEncoding.DecodeString(raw)
	if e != nil {
		return "", 0, domain.Invalid()
	}
	p := strings.Split(string(b), "|")
	if len(p) != 3 || (p[0] != "a" && p[0] != "o") || p[2] != binding {
		return "", 0, domain.Invalid()
	}
	n, e := strconv.ParseInt(p[1], 10, 64)
	if e != nil || n < 0 || strconv.FormatInt(n, 10) != p[1] {
		return "", 0, domain.Invalid()
	}
	return p[0], n, nil
}
