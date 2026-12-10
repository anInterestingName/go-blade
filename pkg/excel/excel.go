// Package excel 提供零外部依赖、基于结构体标签 (`excel:"column:账号;index:0"`) 驱动的泛型表格导入导出引擎。
// 支持带 UTF-8 BOM 的标准 CSV 流式导出（Excel 完美直开不乱码、64 位雪花 ID 精度无损保留）
// 与自动结合 `pkg/validator` 逐行结构化校验、输出精确行号中文错误明细的批量导入能力。
package excel

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/validator"
	"github.com/go-blade/pkg/xerr"
)

// DefaultMaxImportBytes 限制单次 CSV 流式导入允许读取的最大字节数（20 MiB）。
const DefaultMaxImportBytes int64 = 20 * 1024 * 1024

var columnMetaCache sync.Map // map[reflect.Type][]columnMeta

// UTF8BOM 是 UTF-8 字节序标记，用于确保 Microsoft Excel 打开导出的 CSV 表格时中文不乱码。
var UTF8BOM = []byte{0xEF, 0xBB, 0xBF}

// RowError 记录表格导入过程中单行数据的校验或类型转换失败明细。
type RowError struct {
	// Row 发生错误的表格行号（从 1 开始计数，表头为第 1 行，首条数据为第 2 行）
	Row int `json:"row"`
	// Message 当前请求语言的错误原因描述。
	Message string `json:"message"`
	english bool
}

// Error 实现 error 接口，输出带行号的错误提示。
func (e RowError) Error() string {
	if e.english {
		return fmt.Sprintf("Row %d: %s", e.Row, e.Message)
	}
	return fmt.Sprintf("第 %d 行: %s", e.Row, e.Message)
}

// ImportResult 封装泛型表格批量导入的解析结果。
type ImportResult[T any] struct {
	// Records 通过字段类型解析与 validator.ValidateStruct 校验的合法记录列表
	Records []T `json:"records"`
	// RecordRows 记录每条合法数据在原始文件中的起始行号，供后续持久化失败定位使用。
	RecordRows []int `json:"-"`
	// Errors 校验或解析失败的行级错误列表
	Errors  []RowError `json:"errors,omitempty"`
	english bool
}

// HasErrors 判断导入过程中是否存在校验失败的数据行。
func (r *ImportResult[T]) HasErrors() bool {
	return r != nil && len(r.Errors) > 0
}

// ErrorSummary 按导入请求语言汇总失败行提示。
func (r *ImportResult[T]) ErrorSummary() string {
	if r == nil || len(r.Errors) == 0 {
		return ""
	}
	parts := make([]string, 0, len(r.Errors))
	for _, e := range r.Errors {
		parts = append(parts, e.Error())
	}
	if r.english {
		return strings.Join(parts, "; ")
	}
	return strings.Join(parts, "；")
}

type columnMeta struct {
	fieldIndex int
	fieldName  string
	columnName string
	columnEN   string
	orderIndex int
	hasIndex   bool
}

func (c columnMeta) name(ctx context.Context) string {
	if c.columnEN != "" && i18n.IsEnglish(ctx) {
		return c.columnEN
	}
	return c.columnName
}

// extractColumns 解析目标结构体类型的导出字段与 `excel` 标签元数据（按类型缓存，调用方只读使用）。
func extractColumns(ctx context.Context, structType reflect.Type) ([]columnMeta, error) {
	for structType.Kind() == reflect.Ptr {
		structType = structType.Elem()
	}
	if structType.Kind() != reflect.Struct {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "excel 目标类型必须为结构体", "The CSV record type must be a struct")
	}
	if cached, ok := columnMetaCache.Load(structType); ok {
		return cached.([]columnMeta), nil
	}

	var cols []columnMeta
	for i := 0; i < structType.NumField(); i++ {
		f := structType.Field(i)
		if f.PkgPath != "" {
			continue
		}
		rawTag := strings.TrimSpace(f.Tag.Get("excel"))
		if rawTag == "-" {
			continue
		}

		colName := ""
		columnEN := strings.TrimSpace(f.Tag.Get("label_en"))
		orderIdx := i
		hasIdx := false

		if rawTag != "" {
			// 支持 `excel:"账号"` 简写或 `excel:"column:账号;index:0"` 键值格式
			if !strings.Contains(rawTag, ":") && !strings.Contains(rawTag, ";") && !strings.Contains(rawTag, ",") {
				colName = rawTag
			} else {
				sep := ";"
				if !strings.Contains(rawTag, ";") && strings.Contains(rawTag, ",") {
					sep = ","
				}
				for _, part := range strings.Split(rawTag, sep) {
					part = strings.TrimSpace(part)
					if part == "" {
						continue
					}
					k, v, ok := strings.Cut(part, ":")
					if !ok {
						k, v, ok = strings.Cut(part, "=")
					}
					if !ok {
						if colName == "" {
							colName = part
						}
						continue
					}
					k = strings.ToLower(strings.TrimSpace(k))
					v = strings.TrimSpace(v)
					switch k {
					case "column", "name", "title", "header":
						colName = v
					case "column_en":
						if v != "" {
							columnEN = v
						}
					case "index", "order", "sort":
						if parsed, err := strconv.Atoi(v); err == nil {
							orderIdx = parsed
							hasIdx = true
						}
					}
				}
			}
		}

		if colName == "" {
			if label := strings.TrimSpace(f.Tag.Get("label")); label != "" {
				colName = label
			} else if jsonTag := strings.TrimSpace(f.Tag.Get("json")); jsonTag != "" {
				name := strings.TrimSpace(strings.Split(jsonTag, ",")[0])
				if name != "" && name != "-" {
					colName = name
				}
			}
		}
		if colName == "" {
			colName = f.Name
		}

		cols = append(cols, columnMeta{
			fieldIndex: i,
			fieldName:  f.Name,
			columnName: colName,
			columnEN:   columnEN,
			orderIndex: orderIdx,
			hasIndex:   hasIdx,
		})
	}

	sort.SliceStable(cols, func(i, j int) bool {
		if cols[i].hasIndex && cols[j].hasIndex {
			return cols[i].orderIndex < cols[j].orderIndex
		}
		if cols[i].hasIndex != cols[j].hasIndex {
			return cols[i].hasIndex
		}
		return cols[i].fieldIndex < cols[j].fieldIndex
	})

	columnMetaCache.Store(structType, cols)
	return cols, nil
}

// Export 将泛型结构体切片导出为带 UTF-8 BOM 的标准 CSV 表格字节流并写入 w。
// 自动根據 `excel` 标签生成表头，并将 64 位雪花 ID 完整格式化为十进制字符串以防精度丢失。
func Export[T any](w io.Writer, records []T) error {
	return ExportCtx(context.Background(), w, records)
}

// ExportCtx 按请求语言选择 CSV 表头并写出带 UTF-8 BOM 的内容。
func ExportCtx[T any](ctx context.Context, w io.Writer, records []T) error {
	if w == nil {
		return xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "导出输出流不能为空", "An export output stream is required")
	}

	var zero T
	elemType := reflect.TypeOf(zero)
	if elemType == nil {
		elemType = reflect.TypeOf((*T)(nil)).Elem()
	}
	for elemType.Kind() == reflect.Ptr {
		elemType = elemType.Elem()
	}

	cols, err := extractColumns(ctx, elemType)
	if err != nil {
		return err
	}

	if _, err := w.Write(UTF8BOM); err != nil {
		return err
	}

	cw := csv.NewWriter(w)
	headers := make([]string, len(cols))
	for i, c := range cols {
		headers[i] = c.name(ctx)
	}
	if err := cw.Write(headers); err != nil {
		return err
	}

	row := make([]string, len(cols))
	for _, rec := range records {
		val := reflect.ValueOf(rec)
		for val.Kind() == reflect.Ptr {
			if val.IsNil() {
				break
			}
			val = val.Elem()
		}
		if !val.IsValid() || val.Kind() != reflect.Struct {
			continue
		}

		for i, c := range cols {
			fv := val.Field(c.fieldIndex)
			row[i] = formatFieldValue(fv)
		}
		if err := cw.Write(row); err != nil {
			return err
		}
	}

	cw.Flush()
	return cw.Error()
}

// Import 从输入流 r 读取表格数据（自动剥离 UTF-8 BOM），按表头名称或列序号映射至结构体 T，
// 并对每一行数据调用 `validator.ValidateStruct(ctx, &item)` 执行结构化参数校验。
// 返回包含合法记录和按请求语言格式化的行级错误。
func Import[T any](ctx context.Context, r io.Reader) (*ImportResult[T], error) {
	return ImportCtx[T](ctx, r)
}

// ImportCtx 识别中英文 CSV 表头并按请求语言生成校验文案（基于流式 csv.Reader 逐行解析）。
func ImportCtx[T any](ctx context.Context, r io.Reader) (*ImportResult[T], error) {
	if r == nil {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "导入输入流不能为空", "An import input stream is required")
	}

	var zero T
	targetType := reflect.TypeOf(zero)
	if targetType == nil {
		targetType = reflect.TypeOf((*T)(nil)).Elem()
	}
	isPtr := targetType.Kind() == reflect.Ptr
	elemType := targetType
	for elemType.Kind() == reflect.Ptr {
		elemType = elemType.Elem()
	}

	cols, err := extractColumns(ctx, elemType)
	if err != nil {
		return nil, err
	}

	limited := &io.LimitedReader{R: r, N: DefaultMaxImportBytes + 1}
	br := bufio.NewReader(limited)
	if peek, peekErr := br.Peek(len(UTF8BOM)); (peekErr == nil || peekErr == io.EOF) && len(peek) == len(UTF8BOM) && bytes.Equal(peek, UTF8BOM) {
		_, _ = br.Discard(len(UTF8BOM))
	}

	cr := csv.NewReader(br)
	cr.FieldsPerRecord = -1
	cr.TrimLeadingSpace = true
	cr.ReuseRecord = true

	var headerRow []string
	for {
		row, readErr := cr.Read()
		if limited.N <= 0 {
			return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "导入文件大小超出限制（最大允许 %d 字节）", "The import file exceeds the limit of %d bytes"), DefaultMaxImportBytes))
		}
		if readErr == io.EOF {
			return nil, xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "导入文件内容不能为空", "The import file is empty")
		}
		if readErr != nil {
			return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "解析表格格式失败: %v", "Invalid CSV format: %v"), readErr))
		}
		if isRowEmpty(row) {
			continue
		}
		headerRow = append([]string(nil), row...)
		break
	}

	colMap := buildHeaderColumnMap(headerRow, cols)

	result := &ImportResult[T]{
		english: i18n.IsEnglish(ctx),
	}

	for {
		cells, readErr := cr.Read()
		if limited.N <= 0 {
			return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "导入文件大小超出限制（最大允许 %d 字节）", "The import file exceeds the limit of %d bytes"), DefaultMaxImportBytes))
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf(i18n.Text(ctx, "解析表格格式失败: %v", "Invalid CSV format: %v"), readErr))
		}
		if isRowEmpty(cells) {
			continue
		}
		lineNum, _ := cr.FieldPos(0)

		structPtr := reflect.New(elemType)
		structVal := structPtr.Elem()

		var parseErr error
		for cellIdx, rawCell := range cells {
			cm, ok := colMap[cellIdx]
			if !ok {
				continue
			}
			cellVal := strings.TrimSpace(rawCell)
			if cellVal == "" {
				continue
			}
			fieldVal := structVal.Field(cm.fieldIndex)
			if err := setFieldValue(ctx, fieldVal, cellVal, cm.name(ctx)); err != nil {
				parseErr = err
				break
			}
		}

		if parseErr != nil {
			result.Errors = append(result.Errors, RowError{
				Row:     lineNum,
				Message: parseErr.Error(),
				english: result.english,
			})
			continue
		}

		if valErr := validator.ValidateStruct(ctx, structPtr.Interface()); valErr != nil {
			msg := valErr.Error()
			var codeErr *xerr.CodeError
			if errors.As(valErr, &codeErr) {
				msg = codeErr.GetMsg()
			}
			result.Errors = append(result.Errors, RowError{
				Row:     lineNum,
				Message: msg,
				english: result.english,
			})
			continue
		}

		if isPtr {
			result.Records = append(result.Records, structPtr.Interface().(T))
		} else {
			result.Records = append(result.Records, structVal.Interface().(T))
		}
		result.RecordRows = append(result.RecordRows, lineNum)
	}

	return result, nil
}

func buildHeaderColumnMap(headers []string, cols []columnMeta) map[int]columnMeta {
	byName := make(map[string]columnMeta, len(cols)*3)
	for _, c := range cols {
		byName[strings.ToLower(strings.TrimSpace(c.columnName))] = c
		byName[strings.ToLower(strings.TrimSpace(c.fieldName))] = c
	}
	for _, c := range cols {
		if c.columnEN != "" {
			key := strings.ToLower(c.columnEN)
			if _, exists := byName[key]; !exists {
				byName[key] = c
			}
		}
	}

	mapping := make(map[int]columnMeta, len(headers))
	matchedAny := false
	for idx, h := range headers {
		clean := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(h, string(UTF8BOM))))
		if cm, ok := byName[clean]; ok {
			mapping[idx] = cm
			matchedAny = true
		}
	}

	if !matchedAny {
		for idx := range headers {
			if idx < len(cols) {
				mapping[idx] = cols[idx]
			}
		}
	}
	return mapping
}

func isRowEmpty(cells []string) bool {
	for _, c := range cells {
		if strings.TrimSpace(c) != "" {
			return false
		}
	}
	return true
}

func formatFieldValue(v reflect.Value) string {
	for v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return ""
		}
		v = v.Elem()
	}
	if !v.IsValid() {
		return ""
	}
	switch v.Kind() {
	case reflect.String:
		return v.String()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(v.Uint(), 10)
	case reflect.Float32, reflect.Float64:
		return strconv.FormatFloat(v.Float(), 'f', -1, 64)
	case reflect.Bool:
		return strconv.FormatBool(v.Bool())
	default:
		return fmt.Sprintf("%v", v.Interface())
	}
}

func setFieldValue(ctx context.Context, fv reflect.Value, raw string, label string) error {
	if !fv.CanSet() {
		return nil
	}
	if fv.Kind() == reflect.Ptr {
		if fv.IsNil() {
			fv.Set(reflect.New(fv.Type().Elem()))
		}
		fv = fv.Elem()
	}

	switch fv.Kind() {
	case reflect.String:
		fv.SetString(raw)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || fv.OverflowInt(n) {
			return fmt.Errorf(i18n.Text(ctx, "%s必须是整数", "%s must be an integer in the allowed range"), label)
		}
		fv.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || fv.OverflowUint(n) {
			return fmt.Errorf(i18n.Text(ctx, "%s必须是非负整数", "%s must be a non-negative integer in the allowed range"), label)
		}
		fv.SetUint(n)
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil || fv.OverflowFloat(f) {
			return fmt.Errorf(i18n.Text(ctx, "%s必须是有效数字", "%s must be a valid number in the allowed range"), label)
		}
		fv.SetFloat(f)
	case reflect.Bool:
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return fmt.Errorf(i18n.Text(ctx, "%s必须是布尔值", "%s must be a boolean"), label)
		}
		fv.SetBool(b)
	}
	return nil
}
