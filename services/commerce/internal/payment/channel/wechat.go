// Package channel 将渠道协议转换为 Commerce 使用的收款、退款和对账事实。
package channel

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/httpclient"
	"github.com/go-pay/gopay"
	wechat "github.com/go-pay/gopay/wechat/v3"
)

type weChatAdapter struct {
	merchant, app  string
	merchantSerial string
	apiKey, serial string
	privateKeyPEM  string
	publicKeyPEM   string
	pub            *rsa.PublicKey
	http           *httpclient.Client
	sdkOnce        sync.Once
	sdk            *wechat.ClientV3
	sdkErr         error
}

func newWeChat(m Merchant, hc *httpclient.Client) (*weChatAdapter, error) {
	merchantSerial := m.Fields["merchant_serial"]
	apiKey := m.Fields["api_v3_key"]
	serial := m.Fields["platform_serial"]
	privatePEM := m.Fields["private_key"]
	publicPEM := m.Fields["public_key"]
	pub := publicKey(publicPEM)
	if m.MerchantRef == "" || strings.TrimSpace(merchantSerial) == "" || len(apiKey) != 32 ||
		strings.TrimSpace(serial) == "" || privateKey(privatePEM) == nil || pub == nil {
		return nil, ErrCredentials
	}
	return &weChatAdapter{
		merchant:       m.MerchantRef,
		app:            m.AppRef,
		merchantSerial: merchantSerial,
		apiKey:         apiKey,
		serial:         serial,
		privateKeyPEM:  privatePEM,
		publicKeyPEM:   publicPEM,
		pub:            pub,
		http:           hc,
	}, nil
}

func (w *weChatAdapter) clientSDK() (*wechat.ClientV3, error) {
	w.sdkOnce.Do(func() {
		client, err := wechat.NewClientV3(w.merchant, w.merchantSerial, w.apiKey, w.privateKeyPEM)
		if err != nil {
			w.sdkErr = ErrCredentials
			return
		}
		if err := client.AutoVerifySignByPublicKey([]byte(w.publicKeyPEM), w.serial); err != nil {
			w.sdkErr = ErrCredentials
			return
		}
		client.SetHttpClient(sdkClient(w.http, w.verifyResponse))
		w.sdk = client
	})
	if w.sdkErr != nil {
		return nil, w.sdkErr
	}
	return w.sdk, nil
}

func (w *weChatAdapter) verifyResponse(req *http.Request, resp *http.Response) error {
	if resp.StatusCode >= http.StatusInternalServerError {
		return ErrUnknown
	}
	// 下载内容以签名清单的 SHA-1 核对，同时校验体积上限防止被 SDK 静默截断。
	// 其他应答固定使用已配置公钥，并在 SDK 解析前拒绝未知签名，以免 SDK 回退到自动查询平台证书。
	if req.URL.Path == "/v3/billdownload/file" && resp.StatusCode == http.StatusOK {
		body, err := readChannelResponse(resp, maxBillBody)
		if err != nil {
			return err
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		return nil
	}
	body, err := signedResponseBody(resp)
	if err != nil {
		return err
	}
	if !w.verifyMessage(resp.Header, body, time.Now()) {
		return ErrSignature
	}
	return nil
}

func (w *weChatAdapter) verifyMessage(headers http.Header, body []byte, now time.Time) bool {
	for _, key := range NotificationHeaders(WeChat) {
		vals := headers.Values(key)
		if len(vals) != 1 || vals[0] == "" {
			return false
		}
	}
	timestamp := headers.Get("Wechatpay-Timestamp")
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || seconds < now.Add(-5*time.Minute).Unix() || seconds > now.Add(5*time.Minute).Unix() {
		return false
	}
	msg := timestamp + "\n" + headers.Get("Wechatpay-Nonce") + "\n" + string(body) + "\n"
	return headers.Get("Wechatpay-Serial") == w.serial && verifyRSA(w.pub, crypto.SHA256, msg, headers.Get("Wechatpay-Signature"))
}

func (w *weChatAdapter) Checkout(ctx context.Context, r CheckoutRequest) (Checkout, error) {
	if err := validateCheckout(WeChat, r); err != nil {
		return Checkout{State: PaymentUnknown}, err
	}
	sdk, err := w.clientSDK()
	if err != nil {
		return Checkout{State: PaymentUnknown}, err
	}
	response, err := sdk.V3TransactionNative(ctx, gopay.BodyMap{
		"appid": w.app, "mchid": w.merchant, "out_trade_no": r.OrderNo, "description": r.Subject,
		"notify_url": r.NotifyURL, "time_expire": r.ExpiresAt.UTC().Format(time.RFC3339),
		"amount": gopay.BodyMap{"total": r.AmountFen, "currency": CNY},
	})
	if err != nil {
		return Checkout{State: PaymentUnknown}, channelError(err)
	}
	if response.Code != wechat.Success {
		return Checkout{State: PaymentUnknown}, ErrUnknown
	}
	code := response.Response.CodeUrl
	u, err := url.Parse(code)
	if err != nil || len(code) > 4096 || u.Scheme != "weixin" || u.Host != "wxpay" ||
		u.Path != "/bizpayurl" || u.RawQuery == "" || u.User != nil || u.Fragment != "" {
		return Checkout{State: PaymentUnknown}, ErrMismatch
	}
	return Checkout{State: PaymentPending, Kind: "QR", Value: code}, nil
}

func (w *weChatAdapter) QueryPayment(ctx context.Context, order string) (Payment, error) {
	if !orderNumber.MatchString(order) {
		return Payment{State: PaymentUnknown}, ErrRequest
	}
	sdk, err := w.clientSDK()
	if err != nil {
		return Payment{State: PaymentUnknown}, err
	}
	response, err := sdk.V3TransactionQueryOrder(ctx, wechat.OutTradeNo, order)
	if err != nil {
		return Payment{State: PaymentUnknown}, channelError(err)
	}
	if response.Code != wechat.Success {
		if response.ErrResponse.Code == "ORDER_NOT_EXIST" {
			return Payment{State: PaymentNotFound, OrderNo: order}, nil
		}
		return Payment{State: PaymentUnknown}, ErrUnknown
	}
	row := response.Response
	if row.OutTradeNo != order {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	return w.payment(row.Mchid, row.Appid, row.OutTradeNo, row.TransactionId, row.TradeState,
		row.TradeType, row.SuccessTime, row.Amount)
}

func (w *weChatAdapter) payment(merchant, app, order, trade, state, kind, paidAt string, amount *wechat.Amount) (Payment, error) {
	if merchant != w.merchant || app != w.app {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	switch state {
	case "SUCCESS", "REFUND":
		if kind != "NATIVE" {
			return Payment{State: PaymentUnknown}, ErrMismatch
		}
	case "NOTPAY", "USERPAYING", "PAYERROR", "CLOSED", "REVOKED":
		if kind != "" && kind != "NATIVE" {
			return Payment{State: PaymentUnknown}, ErrMismatch
		}
	default:
		if kind != "NATIVE" {
			return Payment{State: PaymentUnknown}, ErrMismatch
		}
	}
	p := Payment{State: PaymentUnknown, OrderNo: order, TradeNo: trade, MerchantRef: merchant,
		AppRef: app, PaidAt: parsedTime(paidAt, time.RFC3339)}
	if amount != nil {
		p.AmountFen, p.Currency = int64(amount.Total), amount.Currency
	}
	switch state {
	case "SUCCESS", "REFUND":
		p.State, p.HasRefund = PaymentPaid, state == "REFUND"
	case "NOTPAY", "USERPAYING", "PAYERROR":
		p.State = PaymentPending
	case "CLOSED", "REVOKED":
		p.State = PaymentClosed
	}
	if !validPayment(p) {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	return p, nil
}

func (w *weChatAdapter) ClosePayment(ctx context.Context, order string) (PaymentState, error) {
	if !orderNumber.MatchString(order) {
		return PaymentUnknown, ErrRequest
	}
	sdk, err := w.clientSDK()
	if err != nil {
		return PaymentUnknown, err
	}
	response, err := sdk.V3TransactionCloseOrder(ctx, order)
	if err != nil {
		return PaymentUnknown, channelError(err)
	}
	if response.Code != wechat.Success {
		switch response.ErrResponse.Code {
		case "ORDER_NOT_EXIST":
			return PaymentNotFound, nil
		case "ORDER_CLOSED":
			return PaymentClosed, nil
		default:
			return PaymentUnknown, ErrUnknown
		}
	}
	return PaymentClosed, nil
}

func (w *weChatAdapter) VerifyPaymentNotice(ctx context.Context, notice Notice) (Payment, error) {
	ct, _, _ := mime.ParseMediaType(notice.Header.Get("Content-Type"))
	if ct != "application/json" || len(notice.Body) == 0 || len(notice.Body) > maxChannelBody ||
		!w.verifyMessage(notice.Header, notice.Body, time.Now()) {
		return Payment{State: PaymentUnknown}, ErrSignature
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.mch.weixin.qq.com/", bytes.NewReader(notice.Body))
	if err != nil {
		return Payment{State: PaymentUnknown}, ErrSignature
	}
	req.Header = notice.Header.Clone()
	n, err := wechat.V3ParseNotify(req)
	if err != nil || n.EventType != "TRANSACTION.SUCCESS" || n.Resource == nil ||
		n.Resource.Algorithm != "AEAD_AES_256_GCM" || len(n.Resource.Nonce) != 12 {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	row, err := n.DecryptPayCipherText(w.apiKey)
	if err != nil {
		return Payment{State: PaymentUnknown}, ErrSignature
	}
	if row.TradeState != "SUCCESS" {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	return w.payment(row.Mchid, row.Appid, row.OutTradeNo, row.TransactionId, row.TradeState,
		row.TradeType, row.SuccessTime, row.Amount)
}

func (w *weChatAdapter) AcknowledgePayment(persisted bool) Acknowledgement {
	return PaymentAcknowledgement(WeChat, persisted)
}

func (w *weChatAdapter) Refund(ctx context.Context, r RefundRequest) (Refund, error) {
	if err := validateRefund(r); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	sdk, err := w.clientSDK()
	if err != nil {
		return Refund{State: RefundUnknown}, err
	}
	response, err := sdk.V3Refund(ctx, gopay.BodyMap{
		"out_trade_no": r.OrderNo, "out_refund_no": r.RefundNo, "reason": r.Reason,
		"amount": gopay.BodyMap{"refund": r.AmountFen, "total": r.AmountFen, "currency": CNY},
	})
	if err != nil {
		return Refund{State: RefundUnknown}, channelError(err)
	}
	if response.Code != wechat.Success {
		switch response.ErrResponse.Code {
		case "ORDER_NOT_EXIST", "TRADE_OVERDUE", "PARAM_ERROR":
			return Refund{State: RefundFailed, OrderNo: r.OrderNo, RefundNo: r.RefundNo}, nil
		default:
			return Refund{State: RefundUnknown}, ErrUnknown
		}
	}
	row := response.Response
	result, err := w.refund(r, row.OutTradeNo, row.TransactionId, row.OutRefundNo, row.RefundId,
		row.Status, row.SuccessTime, row.Amount)
	if result.State == RefundSucceeded {
		// 以主动查单确认资金终态。
		result.State, result.RefundedAt = RefundPending, time.Time{}
	}
	return result, err
}

func (w *weChatAdapter) QueryRefund(ctx context.Context, r RefundRequest) (Refund, error) {
	if err := validateRefund(r); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	sdk, err := w.clientSDK()
	if err != nil {
		return Refund{State: RefundUnknown}, err
	}
	response, err := sdk.V3RefundQuery(ctx, r.RefundNo, nil)
	if err != nil {
		return Refund{State: RefundUnknown}, channelError(err)
	}
	if response.Code != wechat.Success {
		if response.ErrResponse.Code == "RESOURCE_NOT_EXISTS" {
			return Refund{State: RefundNotFound, OrderNo: r.OrderNo, RefundNo: r.RefundNo}, nil
		}
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	row := response.Response
	return w.refund(r, row.OutTradeNo, row.TransactionId, row.OutRefundNo, row.RefundId,
		row.Status, row.SuccessTime, row.Amount)
}

func (w *weChatAdapter) refund(r RefundRequest, order, trade, refund, number, state, paidAt string, amount *wechat.RefundOrderAmount) (Refund, error) {
	if r.OrderNo != order || (r.TradeNo != "" && r.TradeNo != trade) || r.RefundNo != refund || number == "" ||
		amount == nil || int64(amount.Total) != r.AmountFen || int64(amount.Refund) != r.AmountFen ||
		(amount.Currency != "" && amount.Currency != CNY) {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	result := Refund{State: RefundUnknown, OrderNo: order, TradeNo: trade, RefundNo: refund,
		ChannelNumber: number, AmountFen: int64(amount.Refund), Currency: CNY}
	switch state {
	case "SUCCESS":
		result.RefundedAt = parsedTime(paidAt, time.RFC3339)
		if result.RefundedAt.IsZero() {
			return Refund{State: RefundUnknown}, ErrMismatch
		}
		result.State = RefundSucceeded
	case "PROCESSING":
		result.State = RefundPending
	case "CLOSED":
		result.State = RefundFailed
	}
	return result, nil
}

func (w *weChatAdapter) TradeBill(ctx context.Context, day time.Time) ([]byte, error) {
	if day.IsZero() {
		return nil, ErrRequest
	}
	sdk, err := w.clientSDK()
	if err != nil {
		return nil, err
	}
	response, err := sdk.V3BillTradeBill(ctx, gopay.BodyMap{
		"bill_date": day.In(chinaTime).Format(time.DateOnly), "bill_type": "ALL",
	})
	if err != nil {
		return nil, channelError(err)
	}
	if response.Code != wechat.Success {
		if response.ErrResponse.Code == "NO_STATEMENT_EXIST" || response.ErrResponse.Code == "NO_BILL_EXIST" {
			return nil, nil
		}
		return nil, ErrUnknown
	}
	bill := response.Response
	u, ok := providerURL(bill.DownloadUrl, "api.mch.weixin.qq.com")
	expected, err := hex.DecodeString(bill.HashValue)
	if !ok || u.Path != "/v3/billdownload/file" || bill.HashType != "SHA1" || err != nil || len(expected) != sha1.Size {
		return nil, ErrMismatch
	}
	raw, err := sdk.V3BillDownLoadBill(ctx, bill.DownloadUrl)
	if err != nil {
		return nil, channelError(err)
	}
	if int64(len(raw)) > maxBillBody {
		return nil, ErrUnknown
	}
	hash := sha1.Sum(raw)
	if !bytes.Equal(expected, hash[:]) {
		return nil, ErrSignature
	}
	return raw, nil
}
