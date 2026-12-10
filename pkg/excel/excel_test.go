// Package excel 提供泛型表格导入导出的单元测试。
package excel

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/snowflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLocalizedCSV 验证双语表头、跨语言按名导入和英文原始行号。
func TestLocalizedCSV(t *testing.T) {
	type record struct {
		Name  string `excel:"column:名称;column_en:Display name;index:0" validate:"required" label:"名称" label_en:"Display name"`
		Count int8   `excel:"column:数量;column_en:Item count;index:1" label:"数量"`
	}
	english := i18n.WithLocale(t.Context(), "en")
	rows := []record{{Name: "不变的内容", Count: 4}}
	var buffer bytes.Buffer
	require.NoError(t, ExportCtx(english, &buffer, rows))
	require.Equal(t, "Display name,Item count\n不变的内容,4\n", string(bytes.TrimPrefix(buffer.Bytes(), UTF8BOM)))
	parsed, err := ImportCtx[record](t.Context(), &buffer)
	require.NoError(t, err)
	require.Equal(t, rows, parsed.Records)

	buffer.Reset()
	require.NoError(t, Export(&buffer, rows))
	require.Equal(t, "名称,数量\n不变的内容,4\n", string(bytes.TrimPrefix(buffer.Bytes(), UTF8BOM)))
	input := strings.NewReader("数量,名称\n4,正常\n5,\n\n300,溢出\n")
	result, err := ImportCtx[record](english, input)
	require.NoError(t, err)
	require.Equal(t, []record{{Name: "正常", Count: 4}}, result.Records)
	require.Equal(t, []int{2}, result.RecordRows)
	require.Len(t, result.Errors, 2)
	require.Equal(t, "Row 3: Display name is required", result.Errors[0].Error())
	require.Equal(t, "Row 3: Display name is required; Row 5: Item count must be an integer in the allowed range", result.ErrorSummary())
}

type sampleUserRow struct {
	ID       snowflake.ID `excel:"column:主键ID;index:0" label:"主键ID"`
	Account  string       `excel:"column:登录账号;index:1" validate:"required,min=3" label:"登录账号"`
	Name     string       `excel:"column:用户姓名;index:2" validate:"required" label:"用户姓名"`
	RealName string       `excel:"column:真实姓名;index:3" label:"真实姓名"`
	Phone    string       `excel:"column:手机号码;index:4" validate:"phone" label:"手机号码"`
	Email    string       `excel:"column:电子邮箱;index:5" validate:"email" label:"电子邮箱"`
	DeptID   snowflake.ID `excel:"column:部门ID;index:6" label:"部门ID"`
}

func TestExportAndImport_RoundTrip_And_RowValidation(t *testing.T) {
	records := []sampleUserRow{
		{
			ID:       snowflake.ID(1123598821738675201),
			Account:  "zhangsan",
			Name:     "张三",
			RealName: "张三丰",
			Phone:    "13812345678",
			Email:    "zhangsan@goblade.io",
			DeptID:   snowflake.ID(1123598813738675201),
		},
		{
			ID:       snowflake.ID(1123598821738675202),
			Account:  "lisi",
			Name:     "李四",
			RealName: "李四光",
			Phone:    "13987654321",
			Email:    "lisi@goblade.io",
			DeptID:   snowflake.ID(1123598813738675202),
		},
	}

	var buf bytes.Buffer
	err := Export(&buf, records)
	require.NoError(t, err)

	exportedBytes := buf.Bytes()
	require.True(t, bytes.HasPrefix(exportedBytes, UTF8BOM), "导出的表格必须带有 UTF-8 BOM")
	csvText := string(bytes.TrimPrefix(exportedBytes, UTF8BOM))
	assert.Contains(t, csvText, "主键ID,登录账号,用户姓名,真实姓名,手机号码,电子邮箱,部门ID")
	assert.Contains(t, csvText, "1123598821738675201,zhangsan,张三,张三丰,13812345678,zhangsan@goblade.io,1123598813738675201")

	// 1. 验证合法表格无损导入（含 64 位雪花 ID 精度完整保留）
	res, err := Import[sampleUserRow](context.Background(), bytes.NewReader(exportedBytes))
	require.NoError(t, err)
	assert.False(t, res.HasErrors())
	require.Len(t, res.Records, 2)
	assert.Equal(t, snowflake.ID(1123598821738675201), res.Records[0].ID)
	assert.Equal(t, "zhangsan", res.Records[0].Account)
	assert.Equal(t, "13812345678", res.Records[0].Phone)

	// 2. 验证包含空账号（第 2 行）与非法手机号（第 4 行）的混合表格导入，精准返回行号错误明细
	mixedCSV := strings.Join([]string{
		"登录账号,用户姓名,真实姓名,手机号码,电子邮箱",
		",王五,王五,13811112222,wangwu@goblade.io",
		"zhaoliu,赵六,赵六,13700001111,zhaoliu@goblade.io",
		"sunqi,孙七,孙七,not-a-phone,sunqi@goblade.io",
	}, "\n")

	mixedRes, err := Import[sampleUserRow](context.Background(), strings.NewReader(mixedCSV))
	require.NoError(t, err)
	require.True(t, mixedRes.HasErrors())
	require.Len(t, mixedRes.Records, 1)
	assert.Equal(t, "zhaoliu", mixedRes.Records[0].Account)

	require.Len(t, mixedRes.Errors, 2)
	assert.Equal(t, 2, mixedRes.Errors[0].Row)
	assert.Contains(t, mixedRes.Errors[0].Message, "登录账号不能为空")
	assert.Equal(t, 4, mixedRes.Errors[1].Row)
	assert.Contains(t, mixedRes.Errors[1].Message, "手机号码格式不正确")
	assert.Contains(t, mixedRes.ErrorSummary(), "第 2 行: 登录账号不能为空")
	assert.Contains(t, mixedRes.ErrorSummary(), "第 4 行: 手机号码格式不正确")
}

// TestImport_SourceRowsAndMalformedCSV 验证空行、多行单元格的文件行号以及损坏 CSV 的拒绝行为。
func TestImport_SourceRowsAndMalformedCSV(t *testing.T) {
	result, err := Import[sampleUserRow](context.Background(), strings.NewReader("登录账号,用户姓名\n\nalice,\"第一行\n第二行\"\n\nbob,乙\n"))
	require.NoError(t, err)
	require.Equal(t, []int{3, 6}, result.RecordRows)
	require.Len(t, result.Records, 2)
	for _, input := range []string{"", "   \n  ", "登录账号,用户姓名\nalice,\"unterminated"} {
		_, err := Import[sampleUserRow](context.Background(), strings.NewReader(input))
		require.Error(t, err)
	}
}

type zeroCopyStreamReader struct {
	header []byte
	row    []byte
	rows   int
	offset int
	sent   int
}

func (r *zeroCopyStreamReader) Read(p []byte) (int, error) {
	if r.sent == 0 {
		n := copy(p, r.header[r.offset:])
		r.offset += n
		if r.offset >= len(r.header) {
			r.sent = 1
			r.offset = 0
		}
		return n, nil
	}
	if r.sent > r.rows {
		return 0, io.EOF
	}
	n := copy(p, r.row[r.offset:])
	r.offset += n
	if r.offset >= len(r.row) {
		r.sent++
		r.offset = 0
	}
	return n, nil
}

func TestImportCtx_OversizeStreamBoundedByLimitReader(t *testing.T) {
	type item struct {
		Name string `excel:"column:Name;index:0" validate:"required"`
	}
	// 构造超出 DefaultMaxImportBytes (20 MiB) 的流，验证 ImportCtx 通过 io.LimitReader 立即截断拒绝而非全量 ReadAll OOM。
	row := []byte(strings.Repeat("a", 1020) + "\n")
	huge := &zeroCopyStreamReader{
		header: append(append([]byte(nil), UTF8BOM...), []byte("Name\n")...),
		row:    row,
		rows:   int(DefaultMaxImportBytes/int64(len(row))) + 100,
	}
	_, err := ImportCtx[item](context.Background(), huge)
	require.Error(t, err)
	require.Contains(t, err.Error(), "超出限制")
}
