// Package channel 将渠道协议转换为 Commerce 使用的收款、退款和对账事实。
package channel

import (
	"context"
	"crypto"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
	// 内嵌时区数据库，确保精简容器和无 tzdata 宿主也能加载 Asia/Shanghai。
	_ "time/tzdata"

	"github.com/go-blade/pkg/httpclient"
	"github.com/go-pay/gopay"
	"github.com/go-pay/gopay/alipay"
)

const providerDateTime = "2006-01-02 15:04:05"

type aliAdapter struct {
	merchant, app string
	appPrivateKey string
	wapEnabled    bool
	pub           *rsa.PublicKey
	sdkOnce       sync.Once
	sdk           *alipay.Client
	sdkErr        error
	http          *httpclient.Client
}

func newAlipay(m Merchant, hc *httpclient.Client) (*aliAdapter, error) {
	key := sdkKey(m.Fields["private_key"])
	if m.AppRef == "" || key == "" || privateKey(m.Fields["private_key"]) == nil {
		return nil, ErrCredentials
	}
	return &aliAdapter{
		merchant:      m.MerchantRef,
		app:           m.AppRef,
		appPrivateKey: key,
		wapEnabled:    SupportsMerchant(Alipay, Alipay, Mobile, m.Fields),
		pub:           publicKey(m.Fields["public_key"]),
		http:          hc,
	}, nil
}

func (a *aliAdapter) clientSDK() (*alipay.Client, error) {
	a.sdkOnce.Do(func() {
		client, err := alipay.NewClient(a.app, a.appPrivateKey, true)
		if err != nil {
			a.sdkErr = ErrCredentials
			return
		}
		client.SetLocation(alipay.LocationShanghai)
		client.SetHttpClient(sdkClient(a.http, a.verifyResponse))
		a.sdk = client
	})
	if a.sdkErr != nil {
		return nil, a.sdkErr
	}
	return a.sdk, nil
}

func (a *aliAdapter) verifyResponse(_ *http.Request, resp *http.Response) error {
	if resp.StatusCode != http.StatusOK {
		return ErrUnknown
	}
	raw, err := signedResponseBody(resp)
	if err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return ErrSignature
	}
	var payload json.RawMessage
	for key, value := range fields {
		if strings.HasSuffix(key, "_response") {
			if payload != nil {
				return ErrSignature
			}
			payload = value
		}
	}
	var signature string
	if payload == nil || json.Unmarshal(fields["sign"], &signature) != nil ||
		!verifyRSA(a.pub, crypto.SHA256, string(payload), signature) {
		return ErrSignature
	}
	return nil
}

func (a *aliAdapter) Checkout(ctx context.Context, r CheckoutRequest) (Checkout, error) {
	if err := validateCheckout(Alipay, r); err != nil {
		return Checkout{State: PaymentUnknown}, err
	}
	if r.Terminal == Mobile && !a.wapEnabled {
		return Checkout{State: PaymentUnknown}, ErrUnsupported
	}
	// 每次调用单独构造网页签名参数，避免并发请求混用回跳和通知地址。
	signer, err := alipay.NewClient(a.app, a.appPrivateKey, true)
	if err != nil {
		return Checkout{State: PaymentUnknown}, ErrCredentials
	}
	signer.SetLocation(alipay.LocationShanghai).SetNotifyUrl(r.NotifyURL).SetReturnUrl(r.ReturnURL)
	body := gopay.BodyMap{"out_trade_no": r.OrderNo, "total_amount": fenToYuan(r.AmountFen),
		"subject": r.Subject, "time_expire": r.ExpiresAt.In(chinaTime).Format(providerDateTime),
		"seller_id": a.merchant,
	}
	var rawURL string
	if r.Terminal == Mobile {
		rawURL, err = signer.TradeWapPay(ctx, body)
	} else {
		rawURL, err = signer.TradePagePay(ctx, body)
	}
	if err != nil {
		return Checkout{State: PaymentUnknown}, channelError(err)
	}
	if u, ok := providerURL(rawURL, "openapi.alipay.com"); !ok || u.Path != "/gateway.do" || len(rawURL) > 4096 {
		return Checkout{State: PaymentUnknown}, ErrMismatch
	}
	return Checkout{State: PaymentPending, Kind: "REDIRECT", Value: rawURL}, nil
}

func (a *aliAdapter) QueryPayment(ctx context.Context, order string) (Payment, error) {
	if !orderNumber.MatchString(order) {
		return Payment{State: PaymentUnknown}, ErrRequest
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return Payment{State: PaymentUnknown}, err
	}
	r, err := sdk.TradeQuery(ctx, gopay.BodyMap{"out_trade_no": order})
	if err != nil {
		if r != nil && r.Response != nil && r.Response.SubCode == "ACQ.TRADE_NOT_EXIST" {
			return Payment{State: PaymentNotFound, OrderNo: order}, nil
		}
		return Payment{State: PaymentUnknown}, channelError(err)
	}
	if r.Response.OutTradeNo != order {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	p := a.payment(r.Response.TradeStatus, order, r.Response.TradeNo, r.Response.TotalAmount,
		r.Response.TransCurrency, r.Response.SendPayDate)
	if !validPayment(p) {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	return p, nil
}

func (a *aliAdapter) payment(state, order, trade, yuan, currency, paidAt string) Payment {
	if currency == "" {
		currency = CNY // 本期使用境内直连产品。
	}
	amount, _ := yuanToFen(yuan)
	p := Payment{State: PaymentUnknown, OrderNo: order, TradeNo: trade, MerchantRef: a.merchant,
		AppRef: a.app, AmountFen: amount, Currency: currency, PaidAt: parsedTime(paidAt, providerDateTime)}
	switch state {
	case "WAIT_BUYER_PAY":
		p.State = PaymentPending
	case "TRADE_SUCCESS", "TRADE_FINISHED":
		p.State = PaymentPaid
	case "TRADE_CLOSED":
		p.State = PaymentClosed
		if !p.PaidAt.IsZero() {
			p.State, p.HasRefund = PaymentPaid, true
		}
	}
	return p
}

func (a *aliAdapter) ClosePayment(ctx context.Context, order string) (PaymentState, error) {
	if !orderNumber.MatchString(order) {
		return PaymentUnknown, ErrRequest
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return PaymentUnknown, err
	}
	r, err := sdk.TradeClose(ctx, gopay.BodyMap{"out_trade_no": order})
	if err != nil {
		if r != nil && r.Response != nil && r.Response.SubCode == "ACQ.TRADE_NOT_EXIST" {
			return PaymentNotFound, nil
		}
		return PaymentUnknown, channelError(err)
	}
	if r.Response.OutTradeNo != order {
		return PaymentUnknown, ErrMismatch
	}
	return PaymentClosed, nil
}

func (a *aliAdapter) VerifyPaymentNotice(ctx context.Context, notice Notice) (Payment, error) {
	b, err := formNotice(notice)
	if err != nil {
		return Payment{State: PaymentUnknown}, err
	}
	sign := b.GetString("sign")
	if b.GetString("sign_type") != "RSA2" {
		return Payment{State: PaymentUnknown}, ErrSignature
	}
	b.Remove("sign")
	b.Remove("sign_type")
	if !verifyRSA(a.pub, crypto.SHA256, b.EncodeAliPaySignParams(), sign) {
		return Payment{State: PaymentUnknown}, ErrSignature
	}
	if b.GetString("app_id") != a.app || b.GetString("seller_id") != a.merchant {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	p := a.payment(b.GetString("trade_status"), b.GetString("out_trade_no"), b.GetString("trade_no"),
		b.GetString("total_amount"), b.GetString("trans_currency"), b.GetString("gmt_payment"))
	if !validPayment(p) {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	return p, nil
}

func (a *aliAdapter) AcknowledgePayment(persisted bool) Acknowledgement {
	return PaymentAcknowledgement(Alipay, persisted)
}

func (a *aliAdapter) Refund(ctx context.Context, r RefundRequest) (Refund, error) {
	if err := validateRefund(r); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return Refund{State: RefundUnknown}, err
	}
	response, err := sdk.TradeRefund(ctx, gopay.BodyMap{
		"out_trade_no": r.OrderNo, "out_request_no": r.RefundNo, "refund_amount": fenToYuan(r.AmountFen), "refund_reason": r.Reason,
	})
	if err != nil {
		if response != nil && response.Response != nil {
			switch response.Response.SubCode {
			case "ACQ.TRADE_NOT_EXIST", "ACQ.TRADE_HAS_CLOSE", "ACQ.REASON_TRADE_REFUND_FEE_ERR":
				return Refund{State: RefundFailed, OrderNo: r.OrderNo, RefundNo: r.RefundNo}, nil
			}
		}
		return Refund{State: RefundUnknown}, channelError(err)
	}
	row := response.Response
	amount, amountErr := yuanToFen(row.RefundFee)
	if row.OutTradeNo != r.OrderNo || (r.TradeNo != "" && r.TradeNo != row.TradeNo) ||
		amountErr != nil || amount != r.AmountFen || (row.RefundCurrency != "" && row.RefundCurrency != CNY) {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	state := RefundPending
	paidAt := parsedTime(row.GmtRefundPay, providerDateTime)
	if row.FundChange == "Y" && !paidAt.IsZero() {
		state = RefundSucceeded
	}
	return Refund{State: state, OrderNo: row.OutTradeNo, TradeNo: row.TradeNo, RefundNo: r.RefundNo,
		AmountFen: amount, Currency: CNY, RefundedAt: paidAt}, nil
}

func (a *aliAdapter) QueryRefund(ctx context.Context, r RefundRequest) (Refund, error) {
	if err := validateRefund(r); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return Refund{State: RefundUnknown}, err
	}
	response, err := sdk.TradeFastPayRefundQuery(ctx, gopay.BodyMap{
		"out_trade_no": r.OrderNo, "out_request_no": r.RefundNo, "query_options": []string{"gmt_refund_pay"},
	})
	if err != nil {
		return Refund{State: RefundUnknown}, channelError(err)
	}
	row := response.Response
	if row.OutTradeNo == "" && row.OutRequestNo == "" && row.RefundStatus == "" {
		return Refund{State: RefundNotFound, OrderNo: r.OrderNo, RefundNo: r.RefundNo}, nil
	}
	amount, amountErr := yuanToFen(row.RefundAmount)
	if row.OutTradeNo != r.OrderNo || row.OutRequestNo != r.RefundNo ||
		(r.TradeNo != "" && r.TradeNo != row.TradeNo) || amountErr != nil || amount != r.AmountFen {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	state := RefundUnknown
	paidAt := parsedTime(row.GmtRefundPay, providerDateTime)
	if row.RefundStatus == "REFUND_SUCCESS" && !paidAt.IsZero() {
		state = RefundSucceeded
	}
	return Refund{State: state, OrderNo: row.OutTradeNo, TradeNo: row.TradeNo, RefundNo: row.OutRequestNo,
		AmountFen: amount, Currency: CNY, RefundedAt: paidAt}, nil
}

func (a *aliAdapter) TradeBill(ctx context.Context, day time.Time) ([]byte, error) {
	if day.IsZero() {
		return nil, ErrRequest
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return nil, err
	}
	response, err := sdk.DataBillDownloadUrlQuery(ctx, gopay.BodyMap{
		"bill_date": day.In(chinaTime).Format(time.DateOnly), "bill_type": "trade",
	})
	if err != nil {
		if isAlipayBillNotExist(response) {
			return nil, nil
		}
		return nil, channelError(err)
	}
	billURL, allowed := providerURL(response.Response.BillDownloadUrl, "dwbillcenter.alipay.com")
	if !allowed {
		return nil, ErrMismatch
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, billURL.String(), nil)
	if err != nil {
		return nil, ErrMismatch
	}
	resp, err := a.http.DoWithRoute(req, "/payment-bill")
	if err != nil {
		return nil, ErrUnknown
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, ErrUnknown
	}
	return readChannelResponse(resp, maxBillBody)
}

func isAlipayBillNotExist(resp *alipay.DataBillDownloadUrlQueryResponse) bool {
	if resp == nil || resp.Response == nil {
		return false
	}
	sub := strings.ToUpper(strings.TrimSpace(resp.Response.SubCode))
	if sub == "ISP.BILL_NOT_EXIST" || sub == "ACQ.BILL_NOT_EXIST" || sub == "BILL_NOT_EXIST" {
		return true
	}
	return resp.Response.Code == "40004" && strings.Contains(sub, "BILL_NOT_EXIST")
}
