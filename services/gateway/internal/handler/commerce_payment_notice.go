// Package handler 原样转发渠道支付通知并返回协议应答。
package handler

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/zeromicro/go-zero/rest/pathvar"
)

const paymentNoticeLimit = 1 << 20
const paymentNoticePath = commercePaymentPath + "/notify/:channel/:merchant_id"

func isPaymentNoticePath(path string) bool {
	return strings.HasPrefix(path, commercePaymentPath+"/notify/")
}

func isValidPaymentNoticeChannel(channel string) bool {
	switch channel {
	case "ALIPAY", "WECHAT", "ALLINPAY", "EPAY":
		return true
	default:
		return false
	}
}

func isValidPaymentNoticeMerchantID(merchantID string) bool {
	if merchantID == "" || merchantID[0] == '0' {
		return false
	}
	for i := 0; i < len(merchantID); i++ {
		if merchantID[i] < '0' || merchantID[i] > '9' {
			return false
		}
	}
	id, err := strconv.ParseInt(merchantID, 10, 64)
	return err == nil && id > 0 && strconv.FormatInt(id, 10) == merchantID
}

func isPaymentNoticeRequest(r *http.Request) bool {
	if r == nil || !isPaymentNoticePath(r.URL.Path) {
		return false
	}
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		return false
	}
	vars := pathvar.Vars(r)
	channel, merchantID := vars["channel"], vars["merchant_id"]
	if !isValidPaymentNoticeChannel(channel) || !isValidPaymentNoticeMerchantID(merchantID) {
		return false
	}
	return r.URL.Path == commercePaymentPath+"/notify/"+channel+"/"+merchantID
}

func handleCommercePaymentNotice(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		vars := pathvar.Vars(r)
		provider, merchantID := vars["channel"], vars["merchant_id"]
		if r.Method == http.MethodGet && provider != "EPAY" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !isValidPaymentNoticeChannel(provider) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !isValidPaymentNoticeMerchantID(merchantID) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if s.Config.CommerceTenantID == "" || isClientNil(s.CommercePaymentClient) {
			writePaymentNoticeFailure(w, provider)
			return
		}
		contentType := r.Header.Get("Content-Type")
		var raw []byte
		if r.Method == http.MethodGet {
			if len(r.URL.RawQuery) == 0 || len(r.URL.RawQuery) > paymentNoticeLimit {
				writePaymentNoticeFailure(w, provider)
				return
			}
			raw, contentType = []byte(r.URL.RawQuery), "application/x-www-form-urlencoded"
		} else {
			r.Body = http.MaxBytesReader(w, r.Body, paymentNoticeLimit)
			var err error
			raw, err = io.ReadAll(r.Body)
			if err != nil {
				writePaymentNoticeFailure(w, provider)
				return
			}
		}
		in := &v1.PaymentNotificationRequest{Channel: provider, MerchantId: merchantID, ContentType: contentType, Body: raw}
		if provider == "WECHAT" {
			for _, key := range []string{"Wechatpay-Serial", "Wechatpay-Signature", "Wechatpay-Timestamp", "Wechatpay-Nonce"} {
				in.Headers = append(in.Headers, &v1.PaymentNotificationHeader{Name: key, Values: r.Header.Values(key)})
			}
		}
		ctx, cancel := context.WithTimeout(tenant.WithTenant(r.Context(), s.Config.CommerceTenantID), 10*time.Second)
		defer cancel()
		out, err := s.CommercePaymentClient.NotifyPayment(ctx, in, rpc.WithoutRetry())
		if err != nil || out == nil {
			writePaymentNoticeFailure(w, provider)
			return
		}
		if provider == "WECHAT" && out.Status == http.StatusNoContent {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if provider != "WECHAT" && out.Status == http.StatusOK && string(out.Body) == "success" {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, "success")
			return
		}
		writePaymentNoticeFailure(w, provider)
	}
}

func writePaymentNoticeFailure(w http.ResponseWriter, provider string) {
	if provider == "WECHAT" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"code":"FAIL","message":"Notification was not accepted"}`)
		return
	}
	w.Header().Set("Content-Type", "text/plain")
	_, _ = io.WriteString(w, "failure")
}
