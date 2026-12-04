// Package channel 验证交易账单最小字段及压缩格式解析。
package channel

import (
	"archive/zip"
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/text/encoding/simplifiedchinese"
)

// TestParseTradeBill 验证账单退款行和金额单位，以及支付宝压缩与编码格式。
func TestParseTradeBill(t *testing.T) {
	wechat := "公众账号ID,商户号,微信订单号,商户订单号,交易状态,应结订单金额,订单金额,申请退款金额,商户退款单号,微信退款单号,退款状态\n" +
		"`app,`merchant,`trade1,`100,`SUCCESS,`10.00,`12.34,`0.00,`0,`0,\n" +
		"`app,`merchant,`trade1,`100,`REFUND,`0.00,`12.34,`12.34,`R100,`WX100,`SUCCESS\n" +
		"`app,`merchant,`trade2,`200,`REFUND,`0.00,`12.34,`12.34,`R200,`WX200,`PROCESSING\n" +
		"`app,`merchant,`trade3,`300,`REVOKED,`0.00,`12.34,`0.00,`0,`0,\n" +
		"`app,`merchant,`trade4,`400,`CLOSED,`0.00,`12.34,`0.00,`0,`0,\n" +
		"`app,`merchant,`trade5,`500,`PAYERROR,`0.00,`12.34,`0.00,`0,`0,\n" +
		"`app,`merchant,`trade6,`600,`NOTPAY,`0.00,`12.34,`0.00,`0,`0,\n" +
		"总交易单数,应结订单总金额\n7,12.34\n"
	rows, err := ParseTradeBill(WeChat, []byte(wechat))
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.EqualValues(t, 1234, rows[0].AmountFen)
	require.Equal(t, "app", rows[0].AppRef)
	require.True(t, rows[1].IsRefund)
	require.Equal(t, "R100", rows[1].RefundNo)
	require.Equal(t, "WX100", rows[1].ChannelRefundNo)

	// 微信非法/空交易状态仍必须拒绝。
	badState := "公众账号ID,商户号,微信订单号,商户订单号,交易状态,订单金额\n" +
		"`app,`merchant,`trade1,`100,`MYSTERY,`12.34\n"
	_, err = ParseTradeBill(WeChat, []byte(badState))
	require.ErrorIs(t, err, ErrMismatch)

	emptyState := "公众账号ID,商户号,微信订单号,商户订单号,交易状态,订单金额\n" +
		"`app,`merchant,`trade1,`100,,`12.34\n"
	_, err = ParseTradeBill(WeChat, []byte(emptyState))
	require.ErrorIs(t, err, ErrMismatch)

	// 支付宝支持 "退款批次号/请求号" 列名。
	data, err := simplifiedchinese.GBK.NewEncoder().Bytes([]byte(
		"#支付宝业务明细\n支付宝交易号,商户订单号,业务类型,订单金额（元）,退款批次号/请求号\ntrade2,200,交易,12.34,\ntrade2,200,退款,-12.34,R200\n"))
	require.NoError(t, err)
	var raw bytes.Buffer
	archive := zip.NewWriter(&raw)
	file, err := archive.Create("business-detail.csv")
	require.NoError(t, err)
	_, err = file.Write(data)
	require.NoError(t, err)
	require.NoError(t, archive.Close())
	rows, err = ParseTradeBill(Alipay, raw.Bytes())
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.EqualValues(t, 1234, rows[1].AmountFen)
	require.Equal(t, "R200", rows[1].RefundNo)

	// 支付宝不接受微信专属的非成交状态码。
	_, err = ParseTradeBill(Alipay, []byte("支付宝交易号,商户订单号,业务类型,订单金额\ntrade2,200,REVOKED,12.34\n"))
	require.ErrorIs(t, err, ErrMismatch)

	// 空账单字节仍返回 ErrMismatch。
	_, err = ParseTradeBill(WeChat, nil)
	require.ErrorIs(t, err, ErrMismatch)
	_, err = ParseTradeBill(Alipay, nil)
	require.ErrorIs(t, err, ErrMismatch)

	_, err = ParseTradeBill(WeChat, []byte("商户订单号,业务类型\n100,SUCCESS"))
	require.Error(t, err)
}

// TestParseTradeBillLimits 验证 Zip Bomb 解压上限与最大行数上限。
func TestParseTradeBillLimits(t *testing.T) {
	// 单文件高压缩比 Zip Bomb（压缩后仅数十 KB，解压后超过 16MB）。
	var bomb bytes.Buffer
	zw := zip.NewWriter(&bomb)
	f, err := zw.Create("bomb.csv")
	require.NoError(t, err)
	_, err = f.Write(bytes.Repeat([]byte("A"), maxBillBody+1024))
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	require.Less(t, bomb.Len(), maxBillBody)
	_, err = ParseTradeBill(Alipay, bomb.Bytes())
	require.ErrorIs(t, err, ErrMismatch)

	// 多文件总解压体积超限。
	var multi bytes.Buffer
	mw := zip.NewWriter(&multi)
	for _, name := range []string{"summary1.csv", "summary2.csv"} {
		entry, err := mw.Create(name)
		require.NoError(t, err)
		_, err = entry.Write(bytes.Repeat([]byte("B"), (maxBillBody/2)+1024))
		require.NoError(t, err)
	}
	require.NoError(t, mw.Close())
	_, err = ParseTradeBill(Alipay, multi.Bytes())
	require.ErrorIs(t, err, ErrMismatch)

	// 行数超过 maxBillRows（200001 行短数据，总大小远小于 16MB）。
	var rowsBuf strings.Builder
	rowsBuf.Grow(12*(maxBillRows+1) + 64)
	rowsBuf.WriteString("微信订单号,商户订单号,交易状态\n")
	for range maxBillRows + 1 {
		rowsBuf.WriteString("t,o,REVOKED\n")
	}
	require.Less(t, rowsBuf.Len(), maxBillBody)
	_, err = ParseTradeBill(WeChat, []byte(rowsBuf.String()))
	require.ErrorIs(t, err, ErrMismatch)
}
