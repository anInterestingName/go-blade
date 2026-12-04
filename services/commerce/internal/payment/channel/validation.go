// Package channel 将渠道协议转换为 Commerce 使用的收款、退款和对账事实。
package channel

import (
	"fmt"
	"math"
	"mime"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/go-pay/gopay"
)

var orderNumber = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)
var digits = regexp.MustCompile(`^[0-9]+$`)

func validateCheckout(provider string, r CheckoutRequest) error {
	if !Supports(provider, r.Method, r.Terminal) {
		return ErrUnsupported
	}
	notify, ok := secureURL(r.NotifyURL)
	if !ok || notify.RawQuery != "" || !orderNumber.MatchString(r.OrderNo) || r.AmountFen <= 0 ||
		len(r.Subject) > 127 || strings.TrimSpace(r.Subject) == "" || !r.ExpiresAt.After(time.Now()) {
		return ErrRequest
	}
	if r.ReturnURL != "" {
		if _, ok := secureURL(r.ReturnURL); !ok {
			return ErrRequest
		}
	}
	return nil
}

func validateRefund(r RefundRequest) error {
	if !orderNumber.MatchString(r.OrderNo) || !orderNumber.MatchString(r.RefundNo) || r.AmountFen <= 0 {
		return ErrRequest
	}
	return nil
}

func fenToYuan(fen int64) string {
	return fmt.Sprintf("%d.%02d", fen/100, fen%100)
}

func yuanToFen(v string) (int64, error) {
	whole, fraction, hasFraction := strings.Cut(v, ".")
	if !digits.MatchString(whole) || (hasFraction && (len(fraction) > 2 || !digits.MatchString(fraction))) {
		return 0, ErrMismatch
	}
	major, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || major > math.MaxInt64/100 {
		return 0, ErrMismatch
	}
	minor := int64(0)
	if hasFraction {
		minor, _ = strconv.ParseInt(fraction, 10, 64)
		if len(fraction) == 1 {
			minor *= 10
		}
	}
	if math.MaxInt64-major*100 < minor || major == 0 && minor == 0 {
		return 0, ErrMismatch
	}
	return major*100 + minor, nil
}

func integerFen(v string) (int64, error) {
	if !digits.MatchString(v) {
		return 0, ErrMismatch
	}
	total, err := strconv.ParseInt(v, 10, 64)
	if err != nil || total <= 0 {
		return 0, ErrMismatch
	}
	return total, nil
}

func formNotice(n Notice) (gopay.BodyMap, error) {
	ct, _, _ := mime.ParseMediaType(n.Header.Get("Content-Type"))
	if ct != "application/x-www-form-urlencoded" || len(n.Body) == 0 || len(n.Body) > maxChannelBody {
		return nil, ErrSignature
	}
	values, err := url.ParseQuery(string(n.Body))
	if err != nil {
		return nil, ErrSignature
	}
	fields := make(gopay.BodyMap, len(values))
	for key, value := range values {
		if key == "" || len(value) != 1 || strings.ContainsAny(key, "&=") || strings.Contains(value[0], "&") {
			return nil, ErrSignature
		}
		fields.Set(key, value[0])
	}
	return fields, nil
}

func parsedTime(raw, layout string) time.Time {
	t, _ := time.ParseInLocation(layout, raw, chinaTime)
	return t.UTC()
}

func validPayment(p Payment) bool {
	return orderNumber.MatchString(p.OrderNo) &&
		(p.State != PaymentPaid || p.TradeNo != "" && p.AmountFen > 0 && p.Currency == CNY && !p.PaidAt.IsZero())
}
