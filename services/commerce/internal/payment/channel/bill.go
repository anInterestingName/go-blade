// Package channel 将官方交易账单转换为无敏感用户资料的对账记录。
package channel

import (
	"archive/zip"
	"bytes"
	"encoding/csv"
	"errors"
	"io"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/encoding/simplifiedchinese"
)

// BillLine 包含交易账单中用来核对原单、金额及退款的最小字段。
type BillLine struct {
	OrderNo, TradeNo, RefundNo, ChannelRefundNo string
	MerchantRef, AppRef                         string
	AmountFen                                   int64
	IsRefund                                    bool
}

// maxBillRows 限制单份账单最大解析行数，防止高密度短行导致内存膨胀。
const maxBillRows = 200000

var errBillDialect = errors.New("payment bill headers not recognized")

// ParseTradeBill 解析微信交易账单或支付宝业务明细，兼容支付宝 ZIP/GBK 封装。
func ParseTradeBill(provider string, raw []byte) ([]BillLine, error) {
	if len(raw) == 0 || len(raw) > maxBillBody {
		return nil, ErrMismatch
	}
	switch provider {
	case WeChat:
		return parseBillCSV(provider, raw)
	case Alipay:
		if !bytes.HasPrefix(raw, []byte("PK\x03\x04")) {
			return parseBillCSV(provider, raw)
		}
	default:
		return nil, ErrUnsupported
	}
	reader, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil || len(reader.File) > 8 {
		return nil, ErrMismatch
	}
	var result []BillLine
	var totalUncompressed int64
	for _, entry := range reader.File {
		if entry.FileInfo().IsDir() || !strings.HasSuffix(strings.ToLower(entry.Name), ".csv") {
			continue
		}
		if entry.UncompressedSize64 > maxBillBody {
			return nil, ErrMismatch
		}
		stream, err := entry.Open()
		if err != nil {
			return nil, ErrMismatch
		}
		data, err := io.ReadAll(io.LimitReader(stream, maxBillBody+1))
		_ = stream.Close()
		totalUncompressed += int64(len(data))
		if err != nil || len(data) > maxBillBody || totalUncompressed > maxBillBody {
			return nil, ErrMismatch
		}
		lines, err := parseBillCSV(provider, data)
		if errors.Is(err, errBillDialect) {
			continue
		}
		if err != nil || result != nil {
			return nil, ErrMismatch
		}
		result = lines
	}
	if result == nil {
		return nil, errBillDialect
	}
	return result, nil
}

func parseBillCSV(provider string, data []byte) ([]BillLine, error) {
	if provider == Alipay && !utf8.Valid(data) {
		decoded, err := simplifiedchinese.GBK.NewDecoder().Bytes(data)
		if err != nil {
			return nil, ErrMismatch
		}
		data = decoded
	}
	if !utf8.Valid(data) {
		return nil, ErrMismatch
	}
	data = bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
	reader := csv.NewReader(bytes.NewReader(data))
	reader.FieldsPerRecord = -1
	reader.TrimLeadingSpace = true
	reader.Comment = '#'
	head, err := reader.Read()
	if err != nil {
		return nil, errBillDialect
	}
	columns := make(map[string]int, len(head))
	for i, name := range head {
		name = billCell(name)
		if name == "" {
			continue
		}
		if _, duplicate := columns[name]; duplicate {
			return nil, errBillDialect
		}
		columns[name] = i
	}
	tradeKey, stateKey := "微信订单号", "交易状态"
	if provider == Alipay {
		tradeKey, stateKey = "支付宝交易号", "业务类型"
	}
	for _, required := range []string{"商户订单号", tradeKey, stateKey} {
		if _, ok := columns[required]; !ok {
			return nil, errBillDialect
		}
	}
	out := []BillLine{}
	rowsRead := 0
	for {
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, ErrMismatch
		}
		rowsRead++
		if rowsRead > maxBillRows {
			return nil, ErrMismatch
		}
		if len(row) != 0 && strings.HasPrefix(billCell(row[0]), "总交易单数") {
			return out, nil
		}
		get := func(names ...string) string {
			for _, name := range names {
				if col, ok := columns[name]; ok && col < len(row) {
					return billCell(row[col])
				}
			}
			return ""
		}
		line := BillLine{OrderNo: get("商户订单号"), TradeNo: get(tradeKey), RefundNo: get("商户退款单号", "商户退款请求号", "退款批次号/请求号"),
			MerchantRef: get("商户号"), AppRef: get("公众账号ID"), ChannelRefundNo: get("微信退款单号")}
		var amount string
		switch get(stateKey) {
		case "SUCCESS", "交易":
			amount = get("订单金额", "应结订单金额", "总金额")
		case "REFUND", "退款":
			line.IsRefund = true
			if provider == WeChat && get("退款状态") != "SUCCESS" {
				continue
			}
			amount = get("申请退款金额", "退款金额", "订单金额")
		case "REVOKED", "CLOSED", "PAYERROR", "NOTPAY":
			if provider == WeChat {
				continue
			}
			return nil, ErrMismatch
		default:
			return nil, ErrMismatch
		}
		line.AmountFen, err = yuanToFen(strings.TrimPrefix(amount, "-"))
		if err != nil || line.OrderNo == "" || len(line.OrderNo) > 128 || line.TradeNo == "" || len(line.TradeNo) > 128 ||
			strings.ContainsRune(line.TradeNo, 0) || len(line.RefundNo) > 128 || len(line.ChannelRefundNo) > 128 {
			return nil, ErrMismatch
		}
		out = append(out, line)
	}
}

func billCell(value string) string {
	value = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(value), "`"))
	return strings.TrimSuffix(strings.TrimSuffix(value, "(元)"), "（元）")
}
