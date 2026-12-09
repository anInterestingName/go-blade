package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"sync"

	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type responseDescPlan struct {
	hasForbidden    bool
	hasMask         bool
	hasJSONOverride bool
}

var responseDescPlanCache sync.Map // map[protoreflect.MessageDescriptor]responseDescPlan

func getResponseDescPlan(desc protoreflect.MessageDescriptor) responseDescPlan {
	if desc == nil {
		return responseDescPlan{}
	}
	if cached, ok := responseDescPlanCache.Load(desc); ok {
		return cached.(responseDescPlan)
	}
	plan := inspectResponseDescPlan(desc, make(map[protoreflect.MessageDescriptor]bool))
	actual, _ := responseDescPlanCache.LoadOrStore(desc, plan)
	return actual.(responseDescPlan)
}

func inspectResponseDescPlan(desc protoreflect.MessageDescriptor, visited map[protoreflect.MessageDescriptor]bool) responseDescPlan {
	var plan responseDescPlan
	if desc == nil || isWellKnownProtobufMessage(desc) || visited[desc] {
		return plan
	}
	visited[desc] = true
	for _, spec := range contract.FieldsOf(desc) {
		if spec.WriteOnly || spec.ServerInjected {
			plan.hasForbidden = true
		}
		if spec.Mask != "" && spec.Descriptor.Kind() == protoreflect.StringKind && !spec.Descriptor.IsMap() {
			plan.hasMask = true
		}
		if spec.JSONNameOverride != "" {
			plan.hasJSONOverride = true
		}
		fd := spec.Descriptor
		var child protoreflect.MessageDescriptor
		if fd.IsMap() {
			if valFD := fd.MapValue(); valFD != nil && (valFD.Kind() == protoreflect.MessageKind || valFD.Kind() == protoreflect.GroupKind) {
				child = valFD.Message()
			}
		} else if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
			child = fd.Message()
		}
		if child != nil {
			sub := inspectResponseDescPlan(child, visited)
			plan.hasForbidden = plan.hasForbidden || sub.hasForbidden
			plan.hasMask = plan.hasMask || sub.hasMask
			plan.hasJSONOverride = plan.hasJSONOverride || sub.hasJSONOverride
		}
	}
	return plan
}

func encodeResponse[Resp proto.Message](
	ctx context.Context,
	w http.ResponseWriter,
	route contract.HTTPRouteSpec,
	resp Resp,
	toVO VOAdapterFunc[Resp],
) {
	if route.Binding.ResponseMode == contract.ResponseModeVOAdapter {
		if toVO == nil {
			err := xerr.NewCodeError(xerr.ServerCommonError, "响应 VO 适配器未配置")
			response.ReportServerError(ctx, "gateway_missing_vo_adapter", err)
			response.ResultResponse(ctx, w, nil, xerr.NewCode(xerr.ServerCommonError))
			return
		}
		vo := toVO(resp)
		vo = maskAnyVO(vo)
		response.ResultResponse(ctx, w, vo, nil)
		return
	}

	if IsClientNil(resp) || !resp.ProtoReflect().IsValid() {
		response.ResultResponse(ctx, w, nil, xerr.NewCode(xerr.ServerCommonError))
		return
	}

	// 按运行时真实 Descriptor 查响应计划，兼容接口签名与实际动态响应类型不同（如 SafeOut）的场景。
	runtimeDesc := resp.ProtoReflect().Descriptor()
	plan := getResponseDescPlan(runtimeDesc)
	target := proto.Message(resp)
	if plan.hasMask {
		cloned := proto.Clone(resp)
		if err := sanitizeAndMaskProtoMessage(ctx, cloned.ProtoReflect()); err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		target = cloned
	} else if plan.hasForbidden {
		if err := checkForbiddenProtoFields(ctx, resp.ProtoReflect()); err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
	}

	useProtoNames := route.Binding.JsonNaming != contract.JsonNamingCamelCase
	raw, err := (protojson.MarshalOptions{
		UseProtoNames:     useProtoNames,
		EmitDefaultValues: true,
	}).Marshal(target)
	if err != nil {
		response.ReportServerError(ctx, "gateway_protojson_marshal_failed", err)
		response.ResultResponse(ctx, w, nil, xerr.NewCode(xerr.ServerCommonError))
		return
	}

	if plan.hasJSONOverride {
		rewritten, err := rewriteResponseJSONOverrides(raw, runtimeDesc, useProtoNames)
		if err != nil {
			response.ReportServerError(ctx, "gateway_json_override_rewrite_failed", err)
			response.ResultResponse(ctx, w, nil, xerr.NewCode(xerr.ServerCommonError))
			return
		}
		raw = rewritten
	}

	response.ResultResponse(ctx, w, json.RawMessage(raw), nil)
}

func checkForbiddenProtoFields(ctx context.Context, msg protoreflect.Message) error {
	if !msg.IsValid() || isWellKnownProtobufMessage(msg.Descriptor()) {
		return nil
	}
	for _, spec := range contract.FieldsOf(msg.Descriptor()) {
		fd := spec.Descriptor
		if spec.WriteOnly || spec.ServerInjected {
			populated := false
			switch {
			case fd.IsMap():
				populated = msg.Get(fd).Map().Len() > 0
			case fd.IsList():
				populated = msg.Get(fd).List().Len() > 0
			default:
				populated = msg.Has(fd)
			}
			if populated {
				leakErr := fmt.Errorf("response message %s populated forbidden field %s (write_only=%v, server_injected=%v)",
					msg.Descriptor().FullName(), fd.Name(), spec.WriteOnly, spec.ServerInjected)
				response.ReportServerError(ctx, "contract_write_only_response_leak", leakErr)
				return xerr.NewCode(xerr.ServerCommonError)
			}
			continue
		}
		if fd.IsMap() {
			if valFD := fd.MapValue(); valFD != nil && (valFD.Kind() == protoreflect.MessageKind || valFD.Kind() == protoreflect.GroupKind) {
				mp := msg.Get(fd).Map()
				if mp.Len() > 0 {
					var innerErr error
					mp.Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool {
						if err := checkForbiddenProtoFields(ctx, v.Message()); err != nil {
							innerErr = err
							return false
						}
						return true
					})
					if innerErr != nil {
						return innerErr
					}
				}
			}
			continue
		}
		if fd.IsList() {
			if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				list := msg.Get(fd).List()
				for i := 0; i < list.Len(); i++ {
					if err := checkForbiddenProtoFields(ctx, list.Get(i).Message()); err != nil {
						return err
					}
				}
			}
			continue
		}
		if (fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind) && msg.Has(fd) {
			if err := checkForbiddenProtoFields(ctx, msg.Get(fd).Message()); err != nil {
				return err
			}
		}
	}
	return nil
}

func sanitizeAndMaskProtoMessage(ctx context.Context, msg protoreflect.Message) error {
	if !msg.IsValid() || isWellKnownProtobufMessage(msg.Descriptor()) {
		return nil
	}
	specs := contract.FieldsOf(msg.Descriptor())
	for _, spec := range specs {
		fd := spec.Descriptor
		if spec.WriteOnly || spec.ServerInjected {
			populated := false
			switch {
			case fd.IsMap():
				populated = msg.Get(fd).Map().Len() > 0
			case fd.IsList():
				populated = msg.Get(fd).List().Len() > 0
			default:
				populated = msg.Has(fd)
			}
			if populated {
				msg.Clear(fd)
				leakErr := fmt.Errorf("response message %s populated forbidden field %s (write_only=%v, server_injected=%v)",
					msg.Descriptor().FullName(), fd.Name(), spec.WriteOnly, spec.ServerInjected)
				response.ReportServerError(ctx, "contract_write_only_response_leak", leakErr)
				return xerr.NewCode(xerr.ServerCommonError)
			}
			continue
		}

		if spec.Mask != "" && fd.Kind() == protoreflect.StringKind && !fd.IsMap() {
			if fd.IsList() {
				list := msg.Mutable(fd).List()
				for i := 0; i < list.Len(); i++ {
					masked := crypto.MaskByRule(spec.Mask, list.Get(i).String())
					list.Set(i, protoreflect.ValueOfString(masked))
				}
			} else if msg.Has(fd) {
				masked := crypto.MaskByRule(spec.Mask, msg.Get(fd).String())
				msg.Set(fd, protoreflect.ValueOfString(masked))
			}
		}

		if fd.IsMap() {
			if valFD := fd.MapValue(); valFD != nil && (valFD.Kind() == protoreflect.MessageKind || valFD.Kind() == protoreflect.GroupKind) {
				if msg.Get(fd).Map().Len() > 0 {
					var innerErr error
					msg.Mutable(fd).Map().Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool {
						if err := sanitizeAndMaskProtoMessage(ctx, v.Message()); err != nil {
							innerErr = err
							return false
						}
						return true
					})
					if innerErr != nil {
						return innerErr
					}
				}
			}
			continue
		}

		if fd.IsList() {
			if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				if msg.Get(fd).List().Len() > 0 {
					list := msg.Mutable(fd).List()
					for i := 0; i < list.Len(); i++ {
						if err := sanitizeAndMaskProtoMessage(ctx, list.Get(i).Message()); err != nil {
							return err
						}
					}
				}
			}
			continue
		}

		if (fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind) && msg.Has(fd) {
			if err := sanitizeAndMaskProtoMessage(ctx, msg.Mutable(fd).Message()); err != nil {
				return err
			}
		}
	}
	return nil
}

func rewriteResponseJSONOverrides(raw []byte, desc protoreflect.MessageDescriptor, useProtoNames bool) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, err
	}
	root = rewriteJSONValue(root, desc, useProtoNames)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(root); err != nil {
		return nil, err
	}
	// json.Encoder.Encode 会在末尾追加 '\n'，去掉以保持与 protojson 输出一致的紧凑字节格式。
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func rewriteJSONValue(val any, desc protoreflect.MessageDescriptor, useProtoNames bool) any {
	if desc == nil || isWellKnownProtobufMessage(desc) {
		return val
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return val
	}
	// 构建全新输出映射而非原地改写 obj，避免链式（foo->bar, bar->baz）或互换（a->b, b->a）json_name_override 覆盖后续字段。
	out := make(map[string]any, len(obj))
	handled := make(map[string]struct{}, len(obj))
	for _, spec := range contract.FieldsOf(desc) {
		fd := spec.Descriptor
		protoKey := fd.JSONName()
		if useProtoNames {
			protoKey = string(fd.Name())
		}
		fieldVal, exists := obj[protoKey]
		if !exists {
			continue
		}
		handled[protoKey] = struct{}{}
		switch {
		case fd.IsMap():
			if valFD := fd.MapValue(); valFD != nil && (valFD.Kind() == protoreflect.MessageKind || valFD.Kind() == protoreflect.GroupKind) {
				if m, ok := fieldVal.(map[string]any); ok {
					rewrittenMap := make(map[string]any, len(m))
					for k, item := range m {
						rewrittenMap[k] = rewriteJSONValue(item, valFD.Message(), useProtoNames)
					}
					fieldVal = rewrittenMap
				}
			}
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind {
				if arr, ok := fieldVal.([]any); ok {
					rewrittenArr := make([]any, len(arr))
					for i, item := range arr {
						rewrittenArr[i] = rewriteJSONValue(item, fd.Message(), useProtoNames)
					}
					fieldVal = rewrittenArr
				}
			}
		case fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind:
			fieldVal = rewriteJSONValue(fieldVal, fd.Message(), useProtoNames)
		}
		outKey := protoKey
		if spec.JSONNameOverride != "" {
			outKey = spec.JSONNameOverride
		}
		out[outKey] = fieldVal
	}
	for k, v := range obj {
		if _, ok := handled[k]; !ok {
			if _, exists := out[k]; !exists {
				out[k] = v
			}
		}
	}
	return out
}

func maskAnyVO(vo any) any {
	if vo == nil {
		return nil
	}
	rv := reflect.ValueOf(vo)
	if !crypto.TypeNeedsMask(rv.Type()) {
		return vo
	}
	// 若动态值为非指针值结构体，需复制为可寻址指针后再调用 crypto.MaskStruct，否则字段 CanSet() 为 false 会静默跳过脱敏。
	if rv.Kind() == reflect.Struct {
		ptr := reflect.New(rv.Type())
		ptr.Elem().Set(rv)
		crypto.MaskStruct(ptr.Interface())
		return ptr.Elem().Interface()
	}
	crypto.MaskStruct(vo)
	return vo
}
