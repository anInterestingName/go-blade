package gateway

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/xerr"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type payloadTooLargeError struct {
	err error
}

// Error 返回请求体超过限制的中文错误描述。
func (e *payloadTooLargeError) Error() string {
	return "请求体超过允许大小限制"
}

// Unwrap 返回底层触发请求体超限的原始错误。
func (e *payloadTooLargeError) Unwrap() error {
	return e.err
}

func decodeRequest(r *http.Request, route contract.HTTPRouteSpec, req proto.Message) error {
	if req == nil || !req.ProtoReflect().IsValid() {
		return xerr.NewCodeError(xerr.ServerCommonError, "请求消息实例无效")
	}

	msg := req.ProtoReflect()
	desc := msg.Descriptor()
	naming := route.Binding.JsonNaming
	if naming == contract.JsonNamingUnspecified {
		naming = contract.JsonNamingSnakeCase
	}
	pathVars := pathvar.Vars(r)

	switch route.Binding.RequestMode {
	case contract.RequestModeJSONStrict:
		return decodeJSONRequest(r, msg, desc, naming, pathVars, false)
	case contract.RequestModeJSON:
		return decodeJSONRequest(r, msg, desc, naming, pathVars, true)
	case contract.RequestModeQuery:
		return decodeQueryRequest(r, msg, desc, naming, pathVars)
	case contract.RequestModeIDList:
		return decodeIDListRequest(r, msg, desc, naming, pathVars)
	default:
		return xerr.NewCodeError(xerr.RequestParamError, "不支持的请求解码模式")
	}
}

type fieldMeta struct {
	fd      protoreflect.FieldDescriptor
	spec    contract.FieldSpec
	jsonKey string
}

type lookupCacheKey struct {
	desc   protoreflect.MessageDescriptor
	naming contract.JsonNaming
}

type compiledMessageLookup struct {
	specs          []contract.FieldSpec
	byKey          map[string]fieldMeta
	byProto        map[string]fieldMeta
	byQueryKey     map[string]fieldMeta
	requiredFields []fieldMeta
}

var messageLookupCache sync.Map // map[lookupCacheKey]*compiledMessageLookup

func getCompiledLookup(desc protoreflect.MessageDescriptor, naming contract.JsonNaming) *compiledMessageLookup {
	key := lookupCacheKey{desc: desc, naming: naming}
	if cached, ok := messageLookupCache.Load(key); ok {
		return cached.(*compiledMessageLookup)
	}
	specs := contract.FieldsOf(desc)
	byKey := make(map[string]fieldMeta, len(specs))
	byProto := make(map[string]fieldMeta, len(specs))
	byQueryKey := make(map[string]fieldMeta, len(specs))
	var requiredFields []fieldMeta

	for _, spec := range specs {
		fd := spec.Descriptor
		jsonKey := effectiveFieldJSONName(fd, spec, naming)
		meta := fieldMeta{fd: fd, spec: spec, jsonKey: jsonKey}
		byKey[jsonKey] = meta
		byProto[string(fd.Name())] = meta
		byQueryKey[jsonKey] = meta
		if spec.Required {
			requiredFields = append(requiredFields, meta)
		}
	}
	for _, spec := range specs {
		if spec.ServerInjected {
			continue
		}
		fd := spec.Descriptor
		if fd.IsMap() || fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind || fd.Kind() == protoreflect.BytesKind {
			continue
		}
		jsonKey := effectiveFieldJSONName(fd, spec, naming)
		meta := fieldMeta{fd: fd, spec: spec, jsonKey: jsonKey}
		for _, alias := range spec.QueryAliases {
			if _, exists := byQueryKey[alias]; !exists {
				byQueryKey[alias] = meta
			}
		}
	}

	compiled := &compiledMessageLookup{
		specs:          specs,
		byKey:          byKey,
		byProto:        byProto,
		byQueryKey:     byQueryKey,
		requiredFields: requiredFields,
	}
	actual, _ := messageLookupCache.LoadOrStore(key, compiled)
	return actual.(*compiledMessageLookup)
}

func effectiveFieldJSONName(fd protoreflect.FieldDescriptor, spec contract.FieldSpec, naming contract.JsonNaming) string {
	if spec.JSONNameOverride != "" {
		return spec.JSONNameOverride
	}
	if naming == contract.JsonNamingCamelCase {
		return fd.JSONName()
	}
	return string(fd.Name())
}

func decodeJSONRequest(
	r *http.Request,
	msg protoreflect.Message,
	desc protoreflect.MessageDescriptor,
	naming contract.JsonNaming,
	pathVars map[string]string,
	allowNullOptional bool,
) error {
	if r.Body == nil {
		return xerr.NewCodeError(xerr.RequestParamError, "请求体不能为空")
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return &payloadTooLargeError{err: err}
		}
		return xerr.NewCodeError(xerr.RequestParamError, "读取请求体失败")
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	satisfiedPathKeys, err := validatePathVarsOnly(desc, naming, pathVars)
	if err != nil {
		return err
	}

	tok, err := dec.Token()
	if err != nil {
		return xerr.NewCodeError(xerr.RequestParamError, "请求体必须为合法的 JSON 对象")
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return xerr.NewCodeError(xerr.RequestParamError, "请求体必须为 JSON 对象")
	}

	if err := decodeJSONObjectBodyIntoMessage(dec, msg, desc, naming, allowNullOptional, satisfiedPathKeys); err != nil {
		return err
	}

	// 严禁任何尾随 JSON Token。
	if _, err := dec.Token(); err != io.EOF {
		return xerr.NewCodeError(xerr.RequestParamError, "请求体包含非法尾随数据")
	}

	return applyPathVars(msg, desc, naming, pathVars)
}

func decodeJSONObjectBodyIntoMessage(
	dec *json.Decoder,
	msg protoreflect.Message,
	desc protoreflect.MessageDescriptor,
	naming contract.JsonNaming,
	allowNullOptional bool,
	satisfiedPathKeys map[string]struct{},
) error {
	lookup := getCompiledLookup(desc, naming)
	seenKeys := make(map[string]struct{}, len(lookup.byKey))
	var seenOneofs map[protoreflect.FullName]protoreflect.Name

	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return xerr.NewCodeError(xerr.RequestParamError, "JSON 字段名解析失败")
		}
		key, ok := keyTok.(string)
		if !ok {
			return xerr.NewCodeError(xerr.RequestParamError, "JSON 字段名必须为字符串")
		}

		meta, known := lookup.byKey[key]
		if !known {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("存在未定义或命名不匹配的字段 %q", key))
		}
		if meta.spec.ServerInjected {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("禁止客户端传入受控字段 %q", key))
		}
		if _, dup := seenKeys[key]; dup {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("存在重复的 JSON 字段 %q", key))
		}
		seenKeys[key] = struct{}{}

		skippedNull, err := decodeJSONFieldIntoMessage(dec, msg, meta.fd, meta.spec, naming, allowNullOptional)
		if err != nil {
			return err
		}
		if skippedNull {
			// 在非严格 JSON 模式下，非必填字段值为 null 时忽略该键，但保留 seenKeys 以防止重复键。
			continue
		}

		if oo := meta.fd.ContainingOneof(); oo != nil && !oo.IsSynthetic() {
			if seenOneofs == nil {
				seenOneofs = make(map[protoreflect.FullName]protoreflect.Name, 2)
			}
			if prev, exists := seenOneofs[oo.FullName()]; exists && prev != meta.fd.Name() {
				return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("互斥字段组 %s 不能同时传入多个字段", oo.Name()))
			}
			seenOneofs[oo.FullName()] = meta.fd.Name()
		}
	}

	endTok, err := dec.Token()
	if err != nil {
		return xerr.NewCodeError(xerr.RequestParamError, "JSON 对象未正确闭合")
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return xerr.NewCodeError(xerr.RequestParamError, "JSON 对象结尾格式无效")
	}

	for _, reqField := range lookup.requiredFields {
		if _, ok := seenKeys[reqField.jsonKey]; ok {
			continue
		}
		if satisfiedPathKeys != nil {
			if _, ok := satisfiedPathKeys[string(reqField.fd.Name())]; ok {
				continue
			}
		}
		return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("缺少必填字段 %q", reqField.jsonKey))
	}

	return nil
}

func decodeJSONFieldIntoMessage(
	dec *json.Decoder,
	msg protoreflect.Message,
	fd protoreflect.FieldDescriptor,
	spec contract.FieldSpec,
	naming contract.JsonNaming,
	allowNullOptional bool,
) (skippedNull bool, err error) {
	if fd.IsMap() {
		return decodeJSONMapIntoMessage(dec, msg, fd, spec, naming, allowNullOptional)
	}
	if fd.IsList() {
		return decodeJSONListIntoMessage(dec, msg, fd, spec, naming, allowNullOptional)
	}
	if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
		return decodeJSONSubMessageIntoTarget(
			dec,
			func() protoreflect.Message { return msg.Mutable(fd).Message() },
			fd.Message(),
			spec,
			naming,
			allowNullOptional,
		)
	}
	pv, shouldSet, skippedNull, err := decodeJSONScalarToProtoValue(dec, fd, spec, allowNullOptional, true)
	if err != nil || skippedNull {
		return skippedNull, err
	}
	if shouldSet {
		msg.Set(fd, pv)
	}
	return false, nil
}

func decodeJSONSubMessageIntoTarget(
	dec *json.Decoder,
	targetMsg func() protoreflect.Message,
	desc protoreflect.MessageDescriptor,
	spec contract.FieldSpec,
	naming contract.JsonNaming,
	allowNullOptional bool,
) (bool, error) {
	if isWellKnownProtobufMessage(desc) {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "嵌套对象格式错误")
		}
		trimmed := bytes.TrimSpace(raw)
		return decodeWellKnownIntoTarget(trimmed, targetMsg, desc, spec, allowNullOptional)
	}

	tok, err := dec.Token()
	if err != nil {
		return false, xerr.NewCodeError(xerr.RequestParamError, "嵌套对象格式错误")
	}
	if tok == nil {
		if allowNullOptional && !spec.Required {
			return true, nil
		}
		return false, xerr.NewCodeError(xerr.RequestParamError, "嵌套对象不允许为 null")
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return false, xerr.NewCodeError(xerr.RequestParamError, "请求体必须为 JSON 对象")
	}
	if err := decodeJSONObjectBodyIntoMessage(dec, targetMsg(), desc, naming, allowNullOptional, nil); err != nil {
		return false, err
	}
	return false, nil
}

func isWellKnownProtobufMessage(desc protoreflect.MessageDescriptor) bool {
	if desc == nil {
		return false
	}
	switch string(desc.FullName()) {
	case "google.protobuf.Timestamp",
		"google.protobuf.Duration",
		"google.protobuf.Empty",
		"google.protobuf.Struct",
		"google.protobuf.Value",
		"google.protobuf.ListValue",
		"google.protobuf.BoolValue",
		"google.protobuf.StringValue",
		"google.protobuf.BytesValue",
		"google.protobuf.Int32Value",
		"google.protobuf.UInt32Value",
		"google.protobuf.Int64Value",
		"google.protobuf.UInt64Value",
		"google.protobuf.FloatValue",
		"google.protobuf.DoubleValue",
		"google.protobuf.FieldMask":
		return true
	default:
		return false
	}
}

func decodeWellKnownIntoTarget(
	trimmed []byte,
	targetMsg func() protoreflect.Message,
	desc protoreflect.MessageDescriptor,
	spec contract.FieldSpec,
	allowNullOptional bool,
) (bool, error) {
	fullName := string(desc.FullName())
	if bytes.Equal(trimmed, []byte("null")) {
		// google.protobuf.Value 以 NullValue 表达 JSON null 语义。
		if fullName == "google.protobuf.Value" {
			if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(trimmed, targetMsg().Interface()); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "Value 字段格式无效")
			}
			return false, nil
		}
		if allowNullOptional && !spec.Required {
			return true, nil
		}
		return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字段类型 %s 不允许为 null", desc.Name()))
	}

	subDec := json.NewDecoder(bytes.NewReader(trimmed))
	subDec.UseNumber()

	switch fullName {
	case "google.protobuf.Timestamp", "google.protobuf.Duration", "google.protobuf.FieldMask":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字段类型 %s 必须为字符串", desc.Name()))
		}
		s, ok := tok.(string)
		if !ok {
			return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字段类型 %s 必须为字符串", desc.Name()))
		}
		if fullName != "google.protobuf.FieldMask" && s == "" {
			return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字段类型 %s 不能为空字符串", desc.Name()))
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字段类型 %s 包含多余内容", desc.Name()))
		}

	case "google.protobuf.Empty":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Empty 字段必须为 JSON 对象")
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '{' {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Empty 字段必须为空 JSON 对象")
		}
		if subDec.More() {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Empty 字段不允许包含任何属性")
		}
		endTok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Empty 对象未正确闭合")
		}
		if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Empty 对象结尾无效")
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Empty 字段包含多余内容")
		}
		// 实例化 Empty 目标字段使其标记为 Has=true，无需再跑一次 protojson.Unmarshal。
		_ = targetMsg()
		return false, nil

	case "google.protobuf.Struct":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Struct 字段必须为 JSON 对象")
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '{' {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Struct 字段必须为 JSON 对象")
		}
		if err := validateStrictJSONObjectBody(subDec); err != nil {
			return false, err
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Struct 字段包含多余内容")
		}

	case "google.protobuf.ListValue":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "ListValue 字段必须为 JSON 数组")
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '[' {
			return false, xerr.NewCodeError(xerr.RequestParamError, "ListValue 字段必须为 JSON 数组")
		}
		if err := validateStrictJSONArrayBody(subDec); err != nil {
			return false, err
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "ListValue 字段包含多余内容")
		}

	case "google.protobuf.Value":
		if err := validateStrictJSONValue(subDec); err != nil {
			return false, err
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Value 字段包含多余内容")
		}

	case "google.protobuf.BoolValue":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "BoolValue 字段类型无效")
		}
		if _, ok := tok.(bool); !ok {
			return false, xerr.NewCodeError(xerr.RequestParamError, "BoolValue 字段必须为布尔值")
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "BoolValue 字段包含多余内容")
		}

	case "google.protobuf.StringValue", "google.protobuf.BytesValue":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s 字段类型无效", desc.Name()))
		}
		if _, ok := tok.(string); !ok {
			return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s 字段必须为字符串", desc.Name()))
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("%s 字段包含多余内容", desc.Name()))
		}

	case "google.protobuf.Int32Value":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Int32Value 字段解析失败")
		}
		switch v := tok.(type) {
		case json.Number:
			if _, err := strconv.ParseInt(v.String(), 10, 32); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "Int32Value 数值无效")
			}
		case string:
			if !allowNullOptional {
				return false, xerr.NewCodeError(xerr.RequestParamError, "Int32Value 必须为数字")
			}
			if _, err := strconv.ParseInt(v, 10, 32); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "Int32Value 数值无效")
			}
		default:
			return false, xerr.NewCodeError(xerr.RequestParamError, "Int32Value 类型无效")
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Int32Value 字段包含多余内容")
		}

	case "google.protobuf.UInt32Value":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "UInt32Value 字段解析失败")
		}
		switch v := tok.(type) {
		case json.Number:
			if _, err := strconv.ParseUint(v.String(), 10, 32); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "UInt32Value 数值无效")
			}
		case string:
			if !allowNullOptional {
				return false, xerr.NewCodeError(xerr.RequestParamError, "UInt32Value 必须为数字")
			}
			if _, err := strconv.ParseUint(v, 10, 32); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "UInt32Value 数值无效")
			}
		default:
			return false, xerr.NewCodeError(xerr.RequestParamError, "UInt32Value 类型无效")
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "UInt32Value 字段包含多余内容")
		}

	case "google.protobuf.Int64Value":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Int64Value 字段解析失败")
		}
		switch v := tok.(type) {
		case json.Number:
			if _, err := strconv.ParseInt(v.String(), 10, 64); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "Int64Value 数值无效")
			}
		case string:
			if _, err := strconv.ParseInt(v, 10, 64); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "Int64Value 格式无效")
			}
		default:
			return false, xerr.NewCodeError(xerr.RequestParamError, "Int64Value 类型无效")
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "Int64Value 字段包含多余内容")
		}

	case "google.protobuf.UInt64Value":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "UInt64Value 字段解析失败")
		}
		switch v := tok.(type) {
		case json.Number:
			if _, err := strconv.ParseUint(v.String(), 10, 64); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "UInt64Value 数值无效")
			}
		case string:
			if _, err := strconv.ParseUint(v, 10, 64); err != nil {
				return false, xerr.NewCodeError(xerr.RequestParamError, "UInt64Value 格式无效")
			}
		default:
			return false, xerr.NewCodeError(xerr.RequestParamError, "UInt64Value 类型无效")
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "UInt64Value 字段包含多余内容")
		}

	case "google.protobuf.FloatValue":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "FloatValue 字段解析失败")
		}
		switch v := tok.(type) {
		case json.Number:
			f, err := strconv.ParseFloat(v.String(), 32)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return false, xerr.NewCodeError(xerr.RequestParamError, "FloatValue 数值无效")
			}
		case string:
			if !allowNullOptional {
				return false, xerr.NewCodeError(xerr.RequestParamError, "FloatValue 必须为数字")
			}
			f, err := strconv.ParseFloat(v, 32)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return false, xerr.NewCodeError(xerr.RequestParamError, "FloatValue 数值无效")
			}
		default:
			return false, xerr.NewCodeError(xerr.RequestParamError, "FloatValue 类型无效")
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "FloatValue 字段包含多余内容")
		}

	case "google.protobuf.DoubleValue":
		tok, err := subDec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "DoubleValue 字段解析失败")
		}
		switch v := tok.(type) {
		case json.Number:
			f, err := strconv.ParseFloat(v.String(), 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return false, xerr.NewCodeError(xerr.RequestParamError, "DoubleValue 数值无效")
			}
		case string:
			if !allowNullOptional {
				return false, xerr.NewCodeError(xerr.RequestParamError, "DoubleValue 必须为数字")
			}
			f, err := strconv.ParseFloat(v, 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return false, xerr.NewCodeError(xerr.RequestParamError, "DoubleValue 数值无效")
			}
		default:
			return false, xerr.NewCodeError(xerr.RequestParamError, "DoubleValue 类型无效")
		}
		if _, err := subDec.Token(); err != io.EOF {
			return false, xerr.NewCodeError(xerr.RequestParamError, "DoubleValue 字段包含多余内容")
		}

	default:
		return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("不支持的 Well-Known 类型 %s", desc.FullName()))
	}

	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(trimmed, targetMsg().Interface()); err != nil {
		if fullName == "google.protobuf.BytesValue" {
			return false, xerr.NewCodeError(xerr.RequestParamError, "BytesValue 字段必须为合法的 Base64 字符串")
		}
		return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字段类型 %s 格式无效", desc.Name()))
	}
	return false, nil
}

func validateStrictJSONValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return xerr.NewCodeError(xerr.RequestParamError, "JSON 值格式无效")
	}
	delim, isDelim := tok.(json.Delim)
	if !isDelim {
		return nil
	}
	switch delim {
	case '{':
		return validateStrictJSONObjectBody(dec)
	case '[':
		return validateStrictJSONArrayBody(dec)
	default:
		return xerr.NewCodeError(xerr.RequestParamError, "JSON 值分隔符无效")
	}
}

func validateStrictJSONObjectBody(dec *json.Decoder) error {
	seen := make(map[string]struct{})
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return xerr.NewCodeError(xerr.RequestParamError, "JSON 对象键解析失败")
		}
		key, ok := kTok.(string)
		if !ok {
			return xerr.NewCodeError(xerr.RequestParamError, "JSON 对象键必须为字符串")
		}
		if _, dup := seen[key]; dup {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("存在重复的 JSON 字段 %q", key))
		}
		seen[key] = struct{}{}
		if err := validateStrictJSONValue(dec); err != nil {
			return err
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return xerr.NewCodeError(xerr.RequestParamError, "JSON 对象未正确闭合")
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return xerr.NewCodeError(xerr.RequestParamError, "JSON 对象结尾格式无效")
	}
	return nil
}

func validateStrictJSONArrayBody(dec *json.Decoder) error {
	for dec.More() {
		if err := validateStrictJSONValue(dec); err != nil {
			return err
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return xerr.NewCodeError(xerr.RequestParamError, "JSON 数组未正确闭合")
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != ']' {
		return xerr.NewCodeError(xerr.RequestParamError, "JSON 数组结尾格式无效")
	}
	return nil
}

func decodeJSONMapIntoMessage(
	dec *json.Decoder,
	msg protoreflect.Message,
	fd protoreflect.FieldDescriptor,
	spec contract.FieldSpec,
	naming contract.JsonNaming,
	allowNullOptional bool,
) (bool, error) {
	tok, err := dec.Token()
	if err != nil {
		return false, xerr.NewCodeError(xerr.RequestParamError, "映射字段格式错误")
	}
	if tok == nil {
		if allowNullOptional && !spec.Required {
			return true, nil
		}
		return false, xerr.NewCodeError(xerr.RequestParamError, "映射字段不允许为 null")
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return false, xerr.NewCodeError(xerr.RequestParamError, "映射字段必须为 JSON 对象")
	}

	keyFD := fd.MapKey()
	valFD := fd.MapValue()
	seenMapKeys := make(map[string]struct{})
	mp := msg.Mutable(fd).Map()

	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return false, xerr.NewCodeError(xerr.RequestParamError, "映射键解析失败")
		}
		mk, ok := kTok.(string)
		if !ok {
			return false, xerr.NewCodeError(xerr.RequestParamError, "映射键必须为字符串")
		}
		if _, dup := seenMapKeys[mk]; dup {
			return false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("映射字段存在重复键 %q", mk))
		}
		seenMapKeys[mk] = struct{}{}

		mapKey, err := parseMapKeyToProto(keyFD, mk)
		if err != nil {
			return false, err
		}

		if valFD.Kind() == protoreflect.MessageKind || valFD.Kind() == protoreflect.GroupKind {
			val := mp.NewValue()
			if _, err := decodeJSONSubMessageIntoTarget(
				dec,
				func() protoreflect.Message { return val.Message() },
				valFD.Message(),
				contract.FieldSpec{},
				naming,
				false,
			); err != nil {
				return false, err
			}
			mp.Set(mapKey, val)
		} else {
			pv, shouldSet, _, err := decodeJSONScalarToProtoValue(dec, valFD, contract.FieldSpec{}, false, false)
			if err != nil {
				return false, err
			}
			if shouldSet {
				mp.Set(mapKey, pv)
			}
		}
	}

	endTok, err := dec.Token()
	if err != nil {
		return false, xerr.NewCodeError(xerr.RequestParamError, "映射字段未正确闭合")
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return false, xerr.NewCodeError(xerr.RequestParamError, "映射字段结尾无效")
	}
	return false, nil
}

func decodeJSONListIntoMessage(
	dec *json.Decoder,
	msg protoreflect.Message,
	fd protoreflect.FieldDescriptor,
	spec contract.FieldSpec,
	naming contract.JsonNaming,
	allowNullOptional bool,
) (bool, error) {
	tok, err := dec.Token()
	if err != nil {
		return false, xerr.NewCodeError(xerr.RequestParamError, "数组字段格式错误")
	}
	if tok == nil {
		if allowNullOptional && !spec.Required {
			return true, nil
		}
		return false, xerr.NewCodeError(xerr.RequestParamError, "数组字段不允许为 null")
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '[' {
		return false, xerr.NewCodeError(xerr.RequestParamError, "数组字段必须为 JSON 数组")
	}

	elemSpec := spec
	elemSpec.Required = true // repeated 元素本身不允许为空串 ID 或 null 元素。
	list := msg.Mutable(fd).List()
	isMsgElem := fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind
	for dec.More() {
		if isMsgElem {
			elem := list.NewElement()
			if _, err := decodeJSONSubMessageIntoTarget(
				dec,
				func() protoreflect.Message { return elem.Message() },
				fd.Message(),
				elemSpec,
				naming,
				false,
			); err != nil {
				return false, err
			}
			list.Append(elem)
		} else {
			pv, shouldSet, _, err := decodeJSONScalarToProtoValue(dec, fd, elemSpec, false, false)
			if err != nil {
				return false, err
			}
			if shouldSet {
				list.Append(pv)
			}
		}
	}

	endTok, err := dec.Token()
	if err != nil {
		return false, xerr.NewCodeError(xerr.RequestParamError, "数组字段未正确闭合")
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != ']' {
		return false, xerr.NewCodeError(xerr.RequestParamError, "数组字段结尾无效")
	}
	return false, nil
}

func decodeProtoJSONBytes(s string) ([]byte, error) {
	enc := base64.StdEncoding
	if strings.ContainsAny(s, "-_") {
		enc = base64.URLEncoding
	}
	if len(s)%4 != 0 {
		enc = enc.WithPadding(base64.NoPadding)
	}
	return enc.DecodeString(s)
}

func decodeJSONScalarToProtoValue(
	dec *json.Decoder,
	fd protoreflect.FieldDescriptor,
	spec contract.FieldSpec,
	allowNullOptional bool,
	isTopOrField bool,
) (protoreflect.Value, bool, bool, error) {
	tok, err := dec.Token()
	if err != nil {
		return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, "字段值解析失败")
	}
	if tok == nil {
		if allowNullOptional && isTopOrField && !spec.Required {
			return protoreflect.Value{}, false, true, nil
		}
		return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字段 %q 不允许为 null", fd.Name()))
	}
	if _, isDelim := tok.(json.Delim); isDelim {
		return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("标量字段 %q 不允许传入对象或数组", fd.Name()))
	}

	if spec.IDString {
		s, ok := tok.(string)
		if !ok {
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("标识字段 %q 必须为字符串", fd.Name()))
		}
		if s == "" {
			if spec.Required {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("标识字段 %q 不能为空", fd.Name()))
			}
			if fd.Kind() != protoreflect.StringKind {
				// 非必填 64 位整数在传空串时按零值忽略，避免 protojson 解析 "" 失败。
				return protoreflect.Value{}, false, false, nil
			}
			return protoreflect.ValueOfString(""), true, false, nil
		}
		if err := validateCanonicalIDString(fd.Kind(), s); err != nil {
			return protoreflect.Value{}, false, false, err
		}
		switch fd.Kind() {
		case protoreflect.StringKind:
			return protoreflect.ValueOfString(s), true, false, nil
		case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
			v, _ := strconv.ParseUint(s, 10, 64)
			return protoreflect.ValueOfUint64(v), true, false, nil
		default:
			v, _ := strconv.ParseInt(s, 10, 64)
			return protoreflect.ValueOfInt64(v), true, false, nil
		}
	}

	switch fd.Kind() {
	case protoreflect.BoolKind:
		b, ok := tok.(bool)
		if !ok {
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("布尔字段 %q 类型无效", fd.Name()))
		}
		return protoreflect.ValueOfBool(b), true, false, nil
	case protoreflect.StringKind:
		s, ok := tok.(string)
		if !ok {
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字符串字段 %q 类型无效", fd.Name()))
		}
		return protoreflect.ValueOfString(s), true, false, nil
	case protoreflect.BytesKind:
		s, ok := tok.(string)
		if !ok {
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字符串字段 %q 类型无效", fd.Name()))
		}
		decoded, err := decodeProtoJSONBytes(s)
		if err != nil {
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, "请求参数格式无效")
		}
		return protoreflect.ValueOfBytes(decoded), true, false, nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		switch v := tok.(type) {
		case json.Number:
			n, err := strconv.ParseInt(v.String(), 10, 32)
			if err != nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("整数字段 %q 数值无效", fd.Name()))
			}
			return protoreflect.ValueOfInt32(int32(n)), true, false, nil
		case string:
			if allowNullOptional {
				if n, err := strconv.ParseInt(v, 10, 32); err == nil {
					return protoreflect.ValueOfInt32(int32(n)), true, false, nil
				}
			}
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("整数字段 %q 必须为数字", fd.Name()))
		default:
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("整数字段 %q 类型无效", fd.Name()))
		}
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		switch v := tok.(type) {
		case json.Number:
			n, err := strconv.ParseUint(v.String(), 10, 32)
			if err != nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号整数字段 %q 数值无效", fd.Name()))
			}
			return protoreflect.ValueOfUint32(uint32(n)), true, false, nil
		case string:
			if allowNullOptional {
				if n, err := strconv.ParseUint(v, 10, 32); err == nil {
					return protoreflect.ValueOfUint32(uint32(n)), true, false, nil
				}
			}
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号整数字段 %q 必须为数字", fd.Name()))
		default:
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号整数字段 %q 类型无效", fd.Name()))
		}
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		switch v := tok.(type) {
		case json.Number:
			n, err := strconv.ParseInt(v.String(), 10, 64)
			if err != nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("长整数字段 %q 数值无效", fd.Name()))
			}
			return protoreflect.ValueOfInt64(n), true, false, nil
		case string:
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("长整数字段 %q 格式无效", fd.Name()))
			}
			return protoreflect.ValueOfInt64(n), true, false, nil
		default:
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("长整数字段 %q 类型无效", fd.Name()))
		}
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		switch v := tok.(type) {
		case json.Number:
			n, err := strconv.ParseUint(v.String(), 10, 64)
			if err != nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号长整数字段 %q 数值无效", fd.Name()))
			}
			return protoreflect.ValueOfUint64(n), true, false, nil
		case string:
			n, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号长整数字段 %q 格式无效", fd.Name()))
			}
			return protoreflect.ValueOfUint64(n), true, false, nil
		default:
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号长整数字段 %q 类型无效", fd.Name()))
		}
	case protoreflect.FloatKind:
		num, ok := tok.(json.Number)
		if !ok {
			if s, isStr := tok.(string); isStr && allowNullOptional {
				f, err := strconv.ParseFloat(s, 32)
				if err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
					return protoreflect.ValueOfFloat32(float32(f)), true, false, nil
				}
			}
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("浮点字段 %q 必须为数字", fd.Name()))
		}
		f, err := strconv.ParseFloat(num.String(), 32)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("浮点字段 %q 数值无效", fd.Name()))
		}
		return protoreflect.ValueOfFloat32(float32(f)), true, false, nil
	case protoreflect.DoubleKind:
		num, ok := tok.(json.Number)
		if !ok {
			if s, isStr := tok.(string); isStr && allowNullOptional {
				f, err := strconv.ParseFloat(s, 64)
				if err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
					return protoreflect.ValueOfFloat64(f), true, false, nil
				}
			}
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("双精度浮点字段 %q 必须为数字", fd.Name()))
		}
		f, err := strconv.ParseFloat(num.String(), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("双精度浮点字段 %q 数值无效", fd.Name()))
		}
		return protoreflect.ValueOfFloat64(f), true, false, nil
	case protoreflect.EnumKind:
		switch v := tok.(type) {
		case string:
			ev := fd.Enum().Values().ByName(protoreflect.Name(v))
			if ev == nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("枚举字段 %q 取值无效", fd.Name()))
			}
			return protoreflect.ValueOfEnum(ev.Number()), true, false, nil
		case json.Number:
			n, err := strconv.ParseInt(v.String(), 10, 32)
			if err != nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("枚举字段 %q 取值无效", fd.Name()))
			}
			ev := fd.Enum().Values().ByNumber(protoreflect.EnumNumber(n))
			if ev == nil {
				return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("枚举字段 %q 取值无效", fd.Name()))
			}
			return protoreflect.ValueOfEnum(ev.Number()), true, false, nil
		default:
			return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("枚举字段 %q 类型无效", fd.Name()))
		}
	default:
		return protoreflect.Value{}, false, false, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("字段 %q 类型不支持", fd.Name()))
	}
}

func parseMapKeyToProto(keyFD protoreflect.FieldDescriptor, raw string) (protoreflect.MapKey, error) {
	switch keyFD.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(raw).MapKey(), nil
	case protoreflect.BoolKind:
		switch raw {
		case "true":
			return protoreflect.ValueOfBool(true).MapKey(), nil
		case "false":
			return protoreflect.ValueOfBool(false).MapKey(), nil
		default:
			return protoreflect.MapKey{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("布尔映射键 %q 无效", raw))
		}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || strconv.FormatInt(n, 10) != raw {
			return protoreflect.MapKey{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("整数映射键 %q 无效", raw))
		}
		return protoreflect.ValueOfInt32(int32(n)).MapKey(), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		n, err := strconv.ParseUint(raw, 10, 32)
		if err != nil || strconv.FormatUint(n, 10) != raw {
			return protoreflect.MapKey{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号整数映射键 %q 无效", raw))
		}
		return protoreflect.ValueOfUint32(uint32(n)).MapKey(), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != raw {
			return protoreflect.MapKey{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("长整数映射键 %q 无效", raw))
		}
		return protoreflect.ValueOfInt64(n).MapKey(), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || strconv.FormatUint(n, 10) != raw {
			return protoreflect.MapKey{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号长整数映射键 %q 无效", raw))
		}
		return protoreflect.ValueOfUint64(n).MapKey(), nil
	default:
		return protoreflect.MapKey{}, xerr.NewCodeError(xerr.RequestParamError, "不支持的映射键类型")
	}
}

func validateCanonicalIDString(kind protoreflect.Kind, raw string) error {
	if raw == "" {
		return xerr.NewCodeError(xerr.RequestParamError, "标识字符串不能为空")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return xerr.NewCodeError(xerr.RequestParamError, "标识必须为非负十进制整数字符串")
		}
	}
	if len(raw) > 1 && raw[0] == '0' {
		return xerr.NewCodeError(xerr.RequestParamError, "标识不能包含前导零")
	}
	switch kind {
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || strconv.FormatUint(v, 10) != raw {
			return xerr.NewCodeError(xerr.RequestParamError, "无符号 64 位标识超出合法范围")
		}
	default:
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 || strconv.FormatInt(v, 10) != raw {
			return xerr.NewCodeError(xerr.RequestParamError, "有符号 64 位标识超出合法范围")
		}
	}
	return nil
}

func decodeQueryRequest(
	r *http.Request,
	msg protoreflect.Message,
	desc protoreflect.MessageDescriptor,
	naming contract.JsonNaming,
	pathVars map[string]string,
) error {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return xerr.NewCodeError(xerr.RequestParamError, "查询参数格式错误")
	}

	lookup := getCompiledLookup(desc, naming)
	byQueryKey := lookup.byQueryKey
	seen := make(map[string]struct{}, len(q)+len(pathVars))
	seenKeys := make(map[string]struct{}, len(q))
	seenOneofs := make(map[protoreflect.FullName]protoreflect.Name)

	for k, vals := range q {
		meta, ok := byQueryKey[k]
		if !ok || meta.spec.ServerInjected {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("不支持的查询参数 %q", k))
		}
		if meta.fd.IsMap() || meta.fd.Kind() == protoreflect.MessageKind || meta.fd.Kind() == protoreflect.GroupKind || meta.fd.Kind() == protoreflect.BytesKind {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("查询参数 %q 不支持非标量类型", k))
		}
		if _, dup := seenKeys[string(meta.fd.Name())]; dup {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("查询参数 %q 存在重复别名传值", k))
		}
		seenKeys[string(meta.fd.Name())] = struct{}{}
		if !meta.fd.IsList() {
			if len(vals) > 1 {
				return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("查询参数 %q 不允许重复传值", k))
			}
			raw := vals[0]
			if raw == "" {
				if meta.spec.Required {
					return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("查询参数 %q 不能为空", k))
				}
				continue
			}
			val, err := parseScalarStringToProtoValue(meta.fd, meta.spec, raw)
			if err != nil {
				return err
			}
			if oo := meta.fd.ContainingOneof(); oo != nil && !oo.IsSynthetic() {
				if prev, exists := seenOneofs[oo.FullName()]; exists && prev != meta.fd.Name() {
					return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("互斥字段组 %s 不能同时传入多个字段", oo.Name()))
				}
				seenOneofs[oo.FullName()] = meta.fd.Name()
			}
			msg.Set(meta.fd, val)
			seen[string(meta.fd.Name())] = struct{}{}
			continue
		}

		// repeated 标量字段：支持多键 (?ids=1&ids=2) 以及非纯文本列表的逗号分隔 (?ids=1,2)。
		items, err := splitQueryListItems(meta.fd, meta.spec, vals)
		if err != nil {
			return err
		}
		if len(items) == 0 {
			if meta.spec.Required {
				return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("查询参数 %q 不能为空", k))
			}
			continue
		}
		list := msg.Mutable(meta.fd).List()
		for _, item := range items {
			pv, err := parseScalarStringToProtoValue(meta.fd, meta.spec, item)
			if err != nil {
				return err
			}
			list.Append(pv)
		}
		seen[string(meta.fd.Name())] = struct{}{}
	}

	satisfiedPathKeys, err := validatePathVarsOnly(desc, naming, pathVars)
	if err != nil {
		return err
	}
	if err := applyPathVars(msg, desc, naming, pathVars); err != nil {
		return err
	}
	for k := range satisfiedPathKeys {
		seen[k] = struct{}{}
	}

	for _, reqField := range lookup.requiredFields {
		if _, ok := seen[string(reqField.fd.Name())]; !ok {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("缺少必填参数 %q", reqField.jsonKey))
		}
	}
	return nil
}

func splitQueryListItems(fd protoreflect.FieldDescriptor, spec contract.FieldSpec, vals []string) ([]string, error) {
	if len(vals) == 1 && vals[0] == "" {
		return nil, nil
	}
	splitComma := fd.Kind() != protoreflect.StringKind || spec.IDString
	var out []string
	for _, raw := range vals {
		if splitComma {
			if raw == "" {
				return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("列表参数 %q 包含空元素", fd.Name()))
			}
			parts := strings.Split(raw, ",")
			for _, p := range parts {
				if p == "" {
					return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("列表参数 %q 包含空元素", fd.Name()))
				}
				out = append(out, p)
			}
		} else {
			if raw == "" {
				return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("列表参数 %q 包含空元素", fd.Name()))
			}
			out = append(out, raw)
		}
	}
	return out, nil
}

func decodeIDListRequest(
	r *http.Request,
	msg protoreflect.Message,
	desc protoreflect.MessageDescriptor,
	naming contract.JsonNaming,
	pathVars map[string]string,
) error {
	idsFD := desc.Fields().ByName("ids")
	if idsFD == nil || !idsFD.IsList() {
		return xerr.NewCodeError(xerr.ServerCommonError, "ID_LIST 模式要求请求消息包含 repeated ids 字段")
	}

	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return xerr.NewCodeError(xerr.RequestParamError, "查询参数格式错误")
	}

	lookup := getCompiledLookup(desc, naming)
	byKey := lookup.byKey
	seen := make(map[string]struct{})

	for k, vals := range q {
		if k == "ids" {
			continue
		}
		meta, ok := byKey[k]
		if !ok || meta.spec.ServerInjected || meta.fd.IsList() || meta.fd.IsMap() || meta.fd.Kind() == protoreflect.MessageKind {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("不支持的查询参数 %q", k))
		}
		if len(vals) > 1 {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("查询参数 %q 不允许重复传值", k))
		}
		if vals[0] != "" {
			pv, err := parseScalarStringToProtoValue(meta.fd, meta.spec, vals[0])
			if err != nil {
				return err
			}
			msg.Set(meta.fd, pv)
			seen[string(meta.fd.Name())] = struct{}{}
		}
	}

	if q.Has("ids") {
		rawVals := q["ids"]
		var idStrings []string
		for _, rv := range rawVals {
			if strings.TrimSpace(rv) == "" {
				return xerr.NewCodeError(xerr.RequestParamError, "ID 列表不能为空")
			}
			for _, part := range strings.Split(rv, ",") {
				idStrings = append(idStrings, strings.TrimSpace(part))
			}
		}
		if err := populateIDListField(msg, idsFD, idStrings); err != nil {
			return err
		}
		seen[string(idsFD.Name())] = struct{}{}
	} else {
		if r.Body == nil {
			return xerr.NewCodeError(xerr.RequestParamError, "请求体或 ids 参数不能为空")
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				return &payloadTooLargeError{err: err}
			}
			return xerr.NewCodeError(xerr.RequestParamError, "读取请求体失败")
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		tok, err := dec.Token()
		if err != nil {
			return xerr.NewCodeError(xerr.RequestParamError, "请求体必须为合法的 JSON 对象")
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '{' {
			return xerr.NewCodeError(xerr.RequestParamError, "请求体必须为 JSON 对象")
		}

		seenKeys := make(map[string]struct{})
		var idStrings []string
		hasIDsArray := false
		hasIDsStr := false

		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return xerr.NewCodeError(xerr.RequestParamError, "JSON 字段名解析失败")
			}
			key, ok := kTok.(string)
			if !ok {
				return xerr.NewCodeError(xerr.RequestParamError, "JSON 字段名必须为字符串")
			}
			if _, dup := seenKeys[key]; dup {
				return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("存在重复的 JSON 字段 %q", key))
			}
			seenKeys[key] = struct{}{}

			switch key {
			case "ids":
				hasIDsArray = true
				arrTok, err := dec.Token()
				if err != nil {
					return xerr.NewCodeError(xerr.RequestParamError, "ids 必须为数组")
				}
				if delim, ok := arrTok.(json.Delim); !ok || delim != '[' {
					return xerr.NewCodeError(xerr.RequestParamError, "ids 必须为 JSON 数组")
				}
				for dec.More() {
					elemTok, err := dec.Token()
					if err != nil {
						return xerr.NewCodeError(xerr.RequestParamError, "ids 元素格式无效")
					}
					switch v := elemTok.(type) {
					case string:
						idStrings = append(idStrings, v)
					case json.Number:
						idStrings = append(idStrings, v.String())
					default:
						return xerr.NewCodeError(xerr.RequestParamError, "ID 必须为正整数或正整数字符串")
					}
				}
				endArr, err := dec.Token()
				if err != nil {
					return xerr.NewCodeError(xerr.RequestParamError, "ids 数组未正确闭合")
				}
				if delim, ok := endArr.(json.Delim); !ok || delim != ']' {
					return xerr.NewCodeError(xerr.RequestParamError, "ids 数组结尾无效")
				}
			case "ids_str":
				hasIDsStr = true
				sTok, err := dec.Token()
				if err != nil {
					return xerr.NewCodeError(xerr.RequestParamError, "ids_str 必须为字符串")
				}
				rawStr, ok := sTok.(string)
				if !ok || strings.TrimSpace(rawStr) == "" {
					return xerr.NewCodeError(xerr.RequestParamError, "ids_str 必须为非空字符串")
				}
				for _, part := range strings.Split(rawStr, ",") {
					idStrings = append(idStrings, strings.TrimSpace(part))
				}
			default:
				meta, known := byKey[key]
				if !known || meta.spec.ServerInjected {
					return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("存在未定义或受控字段 %q", key))
				}
				skippedNull, err := decodeJSONFieldIntoMessage(dec, msg, meta.fd, meta.spec, naming, false)
				if err != nil {
					return err
				}
				if !skippedNull {
					seen[string(meta.fd.Name())] = struct{}{}
				}
			}
		}

		endObj, err := dec.Token()
		if err != nil {
			return xerr.NewCodeError(xerr.RequestParamError, "JSON 对象未正确闭合")
		}
		if delim, ok := endObj.(json.Delim); !ok || delim != '}' {
			return xerr.NewCodeError(xerr.RequestParamError, "JSON 对象结尾无效")
		}
		if _, err := dec.Token(); err != io.EOF {
			return xerr.NewCodeError(xerr.RequestParamError, "请求体包含非法尾随数据")
		}
		if hasIDsArray && hasIDsStr {
			return xerr.NewCodeError(xerr.RequestParamError, "不能同时传入 ids 与 ids_str")
		}
		if err := populateIDListField(msg, idsFD, idStrings); err != nil {
			return err
		}
		seen[string(idsFD.Name())] = struct{}{}
	}

	satisfiedPathKeys, err := validatePathVarsOnly(desc, naming, pathVars)
	if err != nil {
		return err
	}
	if err := applyPathVars(msg, desc, naming, pathVars); err != nil {
		return err
	}
	for k := range satisfiedPathKeys {
		seen[k] = struct{}{}
	}

	for _, reqField := range lookup.requiredFields {
		if _, ok := seen[string(reqField.fd.Name())]; !ok {
			return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("缺少必填字段 %q", reqField.jsonKey))
		}
	}
	return nil
}

func populateIDListField(msg protoreflect.Message, idsFD protoreflect.FieldDescriptor, idStrings []string) error {
	if len(idStrings) == 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "ID 列表不能为空")
	}
	list := msg.Mutable(idsFD).List()
	for _, raw := range idStrings {
		if err := validateCanonicalPositiveIDString(idsFD.Kind(), raw); err != nil {
			return err
		}
		switch idsFD.Kind() {
		case protoreflect.StringKind:
			list.Append(protoreflect.ValueOfString(raw))
		case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
			v, _ := strconv.ParseUint(raw, 10, 64)
			list.Append(protoreflect.ValueOfUint64(v))
		default:
			v, _ := strconv.ParseInt(raw, 10, 64)
			list.Append(protoreflect.ValueOfInt64(v))
		}
	}
	return nil
}

func validateCanonicalPositiveIDString(kind protoreflect.Kind, raw string) error {
	if err := validateCanonicalIDString(kind, raw); err != nil {
		return xerr.NewCodeError(xerr.RequestParamError, "ID 必须为有效的正整数")
	}
	if raw == "0" {
		return xerr.NewCodeError(xerr.RequestParamError, "ID 必须为正整数")
	}
	return nil
}

func validatePathVarsOnly(desc protoreflect.MessageDescriptor, naming contract.JsonNaming, pathVars map[string]string) (map[string]struct{}, error) {
	if len(pathVars) == 0 {
		return nil, nil
	}
	lookup := getCompiledLookup(desc, naming)
	satisfied := make(map[string]struct{}, len(pathVars))
	for k, v := range pathVars {
		meta, ok := lookup.byProto[k]
		if !ok {
			meta, ok = lookup.byKey[k]
		}
		if !ok {
			continue
		}
		if meta.spec.ServerInjected {
			return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("禁止路径参数绑定受控字段 %q", k))
		}
		if meta.fd.IsList() || meta.fd.IsMap() || meta.fd.Kind() == protoreflect.MessageKind || meta.fd.Kind() == protoreflect.GroupKind {
			continue
		}
		if v == "" {
			if meta.spec.Required {
				return nil, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("路径参数 %q 不能为空", k))
			}
			continue
		}
		if _, err := parseScalarStringToProtoValue(meta.fd, meta.spec, v); err != nil {
			return nil, err
		}
		satisfied[string(meta.fd.Name())] = struct{}{}
	}
	return satisfied, nil
}

func applyPathVars(msg protoreflect.Message, desc protoreflect.MessageDescriptor, naming contract.JsonNaming, pathVars map[string]string) error {
	if len(pathVars) == 0 {
		return nil
	}
	lookup := getCompiledLookup(desc, naming)
	for k, v := range pathVars {
		if v == "" {
			continue
		}
		meta, ok := lookup.byProto[k]
		if !ok {
			meta, ok = lookup.byKey[k]
		}
		if !ok || meta.fd.IsList() || meta.fd.IsMap() || meta.fd.Kind() == protoreflect.MessageKind || meta.fd.Kind() == protoreflect.GroupKind {
			continue
		}
		pv, err := parseScalarStringToProtoValue(meta.fd, meta.spec, v)
		if err != nil {
			return err
		}
		if oo := meta.fd.ContainingOneof(); oo != nil && !oo.IsSynthetic() {
			if prev := msg.WhichOneof(oo); prev != nil && prev.Name() != meta.fd.Name() {
				return xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("互斥字段组 %s 不能同时传入多个字段", oo.Name()))
			}
		}
		msg.Set(meta.fd, pv)
	}
	return nil
}

func parseScalarStringToProtoValue(fd protoreflect.FieldDescriptor, spec contract.FieldSpec, raw string) (protoreflect.Value, error) {
	if spec.IDString {
		if err := validateCanonicalIDString(fd.Kind(), raw); err != nil {
			return protoreflect.Value{}, err
		}
		switch fd.Kind() {
		case protoreflect.StringKind:
			return protoreflect.ValueOfString(raw), nil
		case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
			v, _ := strconv.ParseUint(raw, 10, 64)
			return protoreflect.ValueOfUint64(v), nil
		default:
			v, _ := strconv.ParseInt(raw, 10, 64)
			return protoreflect.ValueOfInt64(v), nil
		}
	}

	switch fd.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(raw), nil
	case protoreflect.BoolKind:
		switch raw {
		case "true", "1":
			return protoreflect.ValueOfBool(true), nil
		case "false", "0":
			return protoreflect.ValueOfBool(false), nil
		default:
			return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("布尔参数 %q 取值无效", fd.Name()))
		}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || strconv.FormatInt(n, 10) != raw {
			return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("整数参数 %q 取值无效", fd.Name()))
		}
		return protoreflect.ValueOfInt32(int32(n)), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		n, err := strconv.ParseUint(raw, 10, 32)
		if err != nil || strconv.FormatUint(n, 10) != raw {
			return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号整数参数 %q 取值无效", fd.Name()))
		}
		return protoreflect.ValueOfUint32(uint32(n)), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || strconv.FormatInt(n, 10) != raw {
			return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("长整数参数 %q 取值无效", fd.Name()))
		}
		return protoreflect.ValueOfInt64(n), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || strconv.FormatUint(n, 10) != raw {
			return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("无符号长整数参数 %q 取值无效", fd.Name()))
		}
		return protoreflect.ValueOfUint64(n), nil
	case protoreflect.FloatKind:
		f, err := strconv.ParseFloat(raw, 32)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("浮点参数 %q 取值无效", fd.Name()))
		}
		return protoreflect.ValueOfFloat32(float32(f)), nil
	case protoreflect.DoubleKind:
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("双精度浮点参数 %q 取值无效", fd.Name()))
		}
		return protoreflect.ValueOfFloat64(f), nil
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByName(protoreflect.Name(raw)); ev != nil {
			return protoreflect.ValueOfEnum(ev.Number()), nil
		}
		n, err := strconv.ParseInt(raw, 10, 32)
		if err == nil && strconv.FormatInt(n, 10) == raw {
			if ev := fd.Enum().Values().ByNumber(protoreflect.EnumNumber(n)); ev != nil {
				return protoreflect.ValueOfEnum(ev.Number()), nil
			}
		}
		return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("枚举参数 %q 取值无效", fd.Name()))
	default:
		return protoreflect.Value{}, xerr.NewCodeError(xerr.RequestParamError, fmt.Sprintf("参数 %q 类型不支持", fd.Name()))
	}
}

func extractScalarFieldPath(msg protoreflect.Message, path string) string {
	if !msg.IsValid() || path == "" {
		return ""
	}
	parts := strings.Split(path, ".")
	cur := msg
	for i, seg := range parts {
		fd := cur.Descriptor().Fields().ByName(protoreflect.Name(seg))
		if fd == nil {
			return ""
		}
		isLast := i == len(parts)-1
		if !isLast {
			if fd.IsMap() || fd.IsList() || fd.Kind() != protoreflect.MessageKind || !cur.Has(fd) {
				return ""
			}
			cur = cur.Get(fd).Message()
			continue
		}
		if fd.IsMap() || fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
			return ""
		}
		if fd.IsList() {
			list := cur.Get(fd).List()
			if list.Len() == 0 {
				return ""
			}
			items := make([]string, 0, list.Len())
			for j := 0; j < list.Len(); j++ {
				if s := formatScalarProtoValue(fd, list.Get(j)); s != "" {
					items = append(items, s)
				}
			}
			return strings.Join(items, ",")
		}
		if !cur.Has(fd) {
			return ""
		}
		return formatScalarProtoValue(fd, cur.Get(fd))
	}
	return ""
}

func formatScalarProtoValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) string {
	switch fd.Kind() {
	case protoreflect.StringKind:
		return v.String()
	case protoreflect.BoolKind:
		return strconv.FormatBool(v.Bool())
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return strconv.FormatInt(v.Int(), 10)
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return strconv.FormatUint(v.Uint(), 10)
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return strconv.FormatFloat(v.Float(), 'f', -1, 64)
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			return string(ev.Name())
		}
		return strconv.FormatInt(int64(v.Enum()), 10)
	default:
		return ""
	}
}
