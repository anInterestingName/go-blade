// Package channel 将渠道协议转换为 Commerce 使用的收款、退款和对账事实。
package channel

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/httpclient"
	"github.com/go-pay/gopay"
	"github.com/go-pay/gopay/allinpay"
)

const sybDateTime = "20060102150405"

type allinpayAdapter struct {
	merchant, app string
	privateSDKKey string
	publicSDKKey  string
	orgID         string
	pub           *rsa.PublicKey
	http          *httpclient.Client
	sdkOnce       sync.Once
	sdk           *allinpay.Client
	sdkErr        error
}

func newAllinpay(m Merchant, hc *httpclient.Client) (*allinpayAdapter, error) {
	privSDK := sdkKey(m.Fields["private_key"])
	pubSDK := sdkKey(m.Fields["public_key"])
	pub := publicKey(m.Fields["public_key"])
	if m.MerchantRef == "" || m.AppRef == "" || privSDK == "" || pubSDK == "" || privateKey(m.Fields["private_key"]) == nil || pub == nil {
		return nil, ErrCredentials
	}
	return &allinpayAdapter{
		merchant:      m.MerchantRef,
		app:           m.AppRef,
		privateSDKKey: privSDK,
		publicSDKKey:  pubSDK,
		orgID:         m.Fields["org_id"],
		pub:           pub,
		http:          hc,
	}, nil
}

func (a *allinpayAdapter) clientSDK() (*allinpay.Client, error) {
	a.sdkOnce.Do(func() {
		client, err := allinpay.NewClient(a.merchant, a.app, a.privateSDKKey, a.publicSDKKey, true)
		if err != nil {
			a.sdkErr = ErrCredentials
			return
		}
		client.SetOrgId(a.orgID)
		x := sdkClient(a.http, a.verifyResponse)
		transport := x.HttpClient.Transport
		x.SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			// 收银宝的请求签名覆盖表单字段。GoPay 的 Close API 仍使用旧接口路径。
			if req.URL.Path == "/apiweb/unitorder/close" {
				req = req.Clone(req.Context())
				req.URL.Path = "/apiweb/tranx/close"
			}
			return transport.RoundTrip(req)
		}))
		client.SetHttpClient(x)
		a.sdk = client
	})
	if a.sdkErr != nil {
		return nil, a.sdkErr
	}
	return a.sdk, nil
}

func (a *allinpayAdapter) verifyFields(fields gopay.BodyMap) bool {
	sign := fields.GetString("sign")
	fields.Remove("sign")
	signType := fields.GetString("signtype")
	return (signType == "" || signType == "RSA") &&
		verifyRSA(a.pub, crypto.SHA1, fields.EncodeAliPaySignParams(), sign)
}

func (a *allinpayAdapter) verifyResponse(_ *http.Request, resp *http.Response) error {
	if resp.StatusCode != http.StatusOK {
		return ErrUnknown
	}
	body, err := signedResponseBody(resp)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var fields gopay.BodyMap
	if dec.Decode(&fields) != nil || dec.Decode(new(any)) != io.EOF || !a.verifyFields(fields) {
		return ErrSignature
	}
	if fields.GetString("cusid") != a.merchant || fields.GetString("appid") != a.app {
		return ErrMismatch
	}
	return nil
}

func (a *allinpayAdapter) Checkout(ctx context.Context, r CheckoutRequest) (Checkout, error) {
	if err := validateCheckout(Allinpay, r); err != nil {
		return Checkout{State: PaymentUnknown}, err
	}
	if r.AmountFen > 999999999999999 || len(r.NotifyURL) > 256 || len(r.Subject) > 100 {
		return Checkout{State: PaymentUnknown}, ErrRequest
	}
	payType := allinpay.PayTypeAliScan
	if r.Method == WeChat {
		payType = allinpay.PayTypeWXScan
		if time.Until(r.ExpiresAt) > 120*time.Minute {
			return Checkout{State: PaymentUnknown}, ErrRequest
		}
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return Checkout{State: PaymentUnknown}, err
	}
	response, err := sdk.Pay(ctx, gopay.BodyMap{
		"version": "11", "reqsn": r.OrderNo, "paytype": payType, "trxamt": strconv.FormatInt(r.AmountFen, 10),
		"body": r.Subject, "notify_url": r.NotifyURL, "expiretime": r.ExpiresAt.In(chinaTime).Format(sybDateTime),
	})
	if err != nil {
		return Checkout{State: PaymentUnknown}, channelError(err)
	}
	if response.Reqsn != r.OrderNo {
		return Checkout{State: PaymentUnknown}, ErrMismatch
	}
	if response.TrxStatus != "0000" || response.PayInfo == "" {
		return Checkout{State: PaymentUnknown}, ErrUnknown
	}
	if len(response.PayInfo) > 4096 || strings.ContainsAny(response.PayInfo, "\r\n\x00") {
		return Checkout{State: PaymentUnknown}, ErrMismatch
	}
	// 统一下单的 0000 只确认签发二维码，实际收款由通知或查询确认。
	return Checkout{State: PaymentPending, Kind: "QR", Value: response.PayInfo}, nil
}

func allinpayState(code string) PaymentState {
	switch code {
	case "0000":
		return PaymentPaid
	case "1001":
		return PaymentNotFound
	case "2000", "2008", "3088":
		return PaymentPending
	case "3050", "3051":
		return PaymentClosed
	default:
		return PaymentUnknown
	}
}

func allinpayMethod(trxCode string) string {
	switch trxCode {
	case "VSP511", allinpay.PayTypeAliScan:
		return Alipay
	case "VSP501", allinpay.PayTypeWXScan:
		return WeChat
	default:
		return ""
	}
}

func (a *allinpayAdapter) payment(state, order, trade, amount, paidAt, trxCode string) (Payment, error) {
	if state == "" {
		return Payment{State: PaymentUnknown}, ErrUnknown
	}
	p := Payment{State: allinpayState(state), OrderNo: order, TradeNo: trade,
		MerchantRef: a.merchant, AppRef: a.app, Currency: CNY, PaidAt: parsedTime(paidAt, sybDateTime),
		Method: allinpayMethod(trxCode)}
	p.AmountFen, _ = integerFen(amount)
	if !validPayment(p) {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	return p, nil
}

func (a *allinpayAdapter) QueryPayment(ctx context.Context, order string) (Payment, error) {
	if !orderNumber.MatchString(order) {
		return Payment{State: PaymentUnknown}, ErrRequest
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return Payment{State: PaymentUnknown}, err
	}
	row, err := sdk.Query(ctx, allinpay.OrderTypeReqSN, order)
	if err != nil {
		return Payment{State: PaymentUnknown}, channelError(err)
	}
	if row.TrxStatus == "" {
		return Payment{State: PaymentUnknown}, ErrUnknown
	}
	if row.TrxStatus == "1001" && row.Reqsn == "" {
		return Payment{State: PaymentNotFound, OrderNo: order}, nil
	}
	if row.Reqsn != order {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	amount := row.InitAmt
	if amount == "" {
		amount = row.TrxAmt
	}
	return a.payment(row.TrxStatus, row.Reqsn, row.Trxid, amount, row.FinTime, row.TrxCode)
}

func (a *allinpayAdapter) ClosePayment(ctx context.Context, order string) (PaymentState, error) {
	if !orderNumber.MatchString(order) {
		return PaymentUnknown, ErrRequest
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return PaymentUnknown, err
	}
	row, err := sdk.Close(ctx, gopay.BodyMap{"oldreqsn": order, "version": "11"})
	if err != nil {
		return PaymentUnknown, channelError(err)
	}
	switch row.TrxStatus {
	case "0000", "3051":
		return PaymentClosed, nil
	case "1001":
		return PaymentNotFound, nil
	default:
		return PaymentUnknown, ErrUnknown
	}
}

func (a *allinpayAdapter) VerifyPaymentNotice(ctx context.Context, notice Notice) (Payment, error) {
	b, err := formNotice(notice)
	if err != nil || !a.verifyFields(b) {
		return Payment{State: PaymentUnknown}, ErrSignature
	}
	if b.GetString("cusid") != a.merchant || b.GetString("appid") != a.app {
		return Payment{State: PaymentUnknown}, ErrMismatch
	}
	amount := b.GetString("initamt")
	if amount == "" {
		amount = b.GetString("trxamt")
	}
	return a.payment(b.GetString("trxstatus"), b.GetString("cusorderid"), b.GetString("trxid"),
		amount, b.GetString("paytime"), b.GetString("trxcode"))
}

func (a *allinpayAdapter) AcknowledgePayment(persisted bool) Acknowledgement {
	return PaymentAcknowledgement(Allinpay, persisted)
}

func (a *allinpayAdapter) Refund(ctx context.Context, r RefundRequest) (Refund, error) {
	if err := validateRefund(r); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	if r.AmountFen > 999999999999999 {
		return Refund{State: RefundUnknown}, ErrRequest
	}
	body := gopay.BodyMap{"reqsn": r.RefundNo, "trxamt": strconv.FormatInt(r.AmountFen, 10), "version": "11"}
	if r.TradeNo != "" {
		body.Set("oldtrxid", r.TradeNo)
	} else {
		body.Set("oldreqsn", r.OrderNo)
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return Refund{State: RefundUnknown}, err
	}
	row, err := sdk.Refund(ctx, body)
	if err != nil {
		return Refund{State: RefundUnknown}, channelError(err)
	}
	if row.TrxStatus == "" {
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	if row.Reqsn != r.RefundNo {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	state := allinpayRefundState(row.TrxStatus)
	if state == RefundSucceeded {
		state = RefundPending // 金额由查单返回，确认后才能结案。
	}
	return Refund{State: state, OrderNo: r.OrderNo, TradeNo: r.TradeNo, RefundNo: r.RefundNo,
		ChannelNumber: row.Trxid}, nil
}

func allinpayRefundState(state string) RefundState {
	switch state {
	case "0000":
		return RefundSucceeded
	case "1001":
		return RefundNotFound
	case "2000", "2008":
		return RefundPending
	case "3014", "3031", "3051", "3099":
		return RefundFailed
	default:
		return RefundUnknown
	}
}

func (a *allinpayAdapter) QueryRefund(ctx context.Context, r RefundRequest) (Refund, error) {
	if err := validateRefund(r); err != nil {
		return Refund{State: RefundUnknown}, err
	}
	sdk, err := a.clientSDK()
	if err != nil {
		return Refund{State: RefundUnknown}, err
	}
	row, err := sdk.Query(ctx, allinpay.OrderTypeReqSN, r.RefundNo)
	if err != nil {
		return Refund{State: RefundUnknown}, channelError(err)
	}
	if row.TrxStatus == "" {
		return Refund{State: RefundUnknown}, ErrUnknown
	}
	state := allinpayRefundState(row.TrxStatus)
	if state == RefundNotFound && row.Reqsn == "" {
		return Refund{State: state, OrderNo: r.OrderNo, RefundNo: r.RefundNo}, nil
	}
	if row.Reqsn != r.RefundNo {
		return Refund{State: RefundUnknown}, ErrMismatch
	}
	result := Refund{State: state, OrderNo: r.OrderNo, TradeNo: r.TradeNo,
		RefundNo: r.RefundNo, ChannelNumber: row.Trxid, Currency: CNY}
	if state == RefundSucceeded {
		total, err := integerFen(row.TrxAmt)
		when := parsedTime(row.FinTime, sybDateTime)
		if err != nil || total != r.AmountFen || when.IsZero() || row.Trxid == "" {
			return Refund{State: RefundUnknown}, ErrMismatch
		}
		result.AmountFen, result.RefundedAt = total, when
	}
	return result, nil
}

func (a *allinpayAdapter) TradeBill(ctx context.Context, day time.Time) ([]byte, error) {
	// 商户对账文件是独立签约的服务类接口。收银宝统一下单合同通过查单核对。
	return nil, ErrUnsupported
}
