// Package handler 实现网关的路由挂载与 HTTP 到下游 gRPC 的动态协议转换。
package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/validator"
	"github.com/go-blade/pkg/xerr"
	"google.golang.org/grpc"
)

// isClientNil 检查下游 gRPC 客户端接口或其底层指针是否为 nil。
func isClientNil(client any) bool {
	if client == nil {
		return true
	}
	v := reflect.ValueOf(client)
	return (v.Kind() == reflect.Ptr || v.Kind() == reflect.Interface) && v.IsNil()
}

// HandleJSONToGRPC 提供类型安全的泛型 JSON POST/PUT -> Validator 校验 -> gRPC 调用 -> 视图对象转换 -> crypto.MaskStruct 脱敏 -> ResultResponse 统一输出桥接助手。
func HandleJSONToGRPC[Req any, RPCReq any, RPCResp any, VO any](
	clientFn func() any,
	unavailableMsg string,
	toRPCReq func(ctx context.Context, req *Req) (*RPCReq, error),
	callRPC func(ctx context.Context, in *RPCReq, opts ...grpc.CallOption) (*RPCResp, error),
	toVO func(rpcResp *RPCResp) VO,
	beforeResponse ...func(http.ResponseWriter, *http.Request, *RPCResp) error,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if clientFn != nil && isClientNil(clientFn()) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, unavailableMsg))
			return
		}
		var req Req
		decoder := json.NewDecoder(r.Body)
		_, strict := any(&req).(interface{ strictJSON() })
		if strict {
			raw, err := io.ReadAll(r.Body)
			if err != nil || !strictJSONObject(raw, reflect.TypeOf(req)) {
				response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误"))
				return
			}
			decoder = json.NewDecoder(strings.NewReader(string(raw)))
			decoder.DisallowUnknownFields()
		}
		if err := decoder.Decode(&req); err != nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误"))
			return
		}
		if strict {
			var extra any
			if decoder.Decode(&extra) != io.EOF {
				response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误"))
				return
			}
		}
		if err := validator.ValidateStruct(ctx, &req); err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		rpcReq, err := toRPCReq(ctx, &req)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		rpcResp, err := callRPC(ctx, rpcReq)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		vo := toVO(rpcResp)
		for _, hook := range beforeResponse {
			if err := hook(w, r, rpcResp); err != nil {
				response.ResultResponse(ctx, w, nil, err)
				return
			}
		}
		crypto.MaskStruct(&vo)
		response.ResultResponse(ctx, w, vo, nil)
	}
}

// strictJSONObject 拒绝未知、大小写别名、重复、null字段和尾随JSON，避免同一请求存在多种解释。
func strictJSONObject(raw []byte, typ reflect.Type) bool {
	allowed := map[string]bool{}
	for _, field := range reflect.VisibleFields(typ) {
		key := strings.Split(field.Tag.Get("json"), ",")[0]
		if key != "" && key != "-" {
			allowed[key] = true
		}
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	token, err := dec.Token()
	if err != nil || token != json.Delim('{') {
		return false
	}
	seen := map[string]bool{}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return false
		}
		name, ok := key.(string)
		if !ok || !allowed[name] || seen[name] {
			return false
		}
		seen[name] = true
		var value json.RawMessage
		if dec.Decode(&value) != nil || strings.TrimSpace(string(value)) == "null" {
			return false
		}
	}
	if token, err = dec.Token(); err != nil || token != json.Delim('}') {
		return false
	}
	var trailing any
	return dec.Decode(&trailing) == io.EOF
}

// HandleQueryToGRPC 提供类型安全的泛型 HTTP Query/GET -> gRPC 调用 -> 视图对象转换 -> crypto.MaskStruct 脱敏 -> ResultResponse 统一输出桥接助手。
func HandleQueryToGRPC[RPCReq any, RPCResp any, VO any](
	clientFn func() any,
	unavailableMsg string,
	buildRPCReq func(r *http.Request) (*RPCReq, error),
	callRPC func(ctx context.Context, in *RPCReq, opts ...grpc.CallOption) (*RPCResp, error),
	toVO func(rpcResp *RPCResp) VO,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if clientFn != nil && isClientNil(clientFn()) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, unavailableMsg))
			return
		}
		rpcReq, err := buildRPCReq(r)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		rpcResp, err := callRPC(ctx, rpcReq)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		vo := toVO(rpcResp)
		crypto.MaskStruct(&vo)
		response.ResultResponse(ctx, w, vo, nil)
	}
}

// HandleIDListToGRPC 提供类型安全的批量 ID 删除/操作（兼容 Query ids=1,2 与 JSON Body {"ids":[1,2]}）-> gRPC 调用桥接助手。
func HandleIDListToGRPC[RPCReq any, RPCResp any](
	clientFn func() any,
	unavailableMsg string,
	buildRPCReq func(ids []int64) *RPCReq,
	callRPC func(ctx context.Context, in *RPCReq, opts ...grpc.CallOption) (*RPCResp, error),
	extractAffected func(rpcResp *RPCResp) int64,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if clientFn != nil && isClientNil(clientFn()) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServerCommonError, unavailableMsg))
			return
		}
		ids, err := extractIDList(r)
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		rpcResp, err := callRPC(ctx, buildRPCReq(ids))
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		response.ResultResponse(ctx, w, map[string]int64{"affected": extractAffected(rpcResp)}, nil)
	}
}

// parseQueryInt64 解析 URL 查询参数中的 int64 值。
func parseQueryInt64(r *http.Request, key string, defaultVal int64) int64 {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return defaultVal
	}
	if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return v
	}
	return defaultVal
}

// extractIDList 解析请求体或 Query 参数中的 ids 列表（兼容 JSON 数组与逗号分隔字符串）。
func extractIDList(r *http.Request) ([]int64, error) {
	if rawQuery := strings.TrimSpace(r.URL.Query().Get("ids")); rawQuery != "" {
		return splitIDString(rawQuery)
	}
	var payload struct {
		IDs    []snowflake.ID `json:"ids"`
		IDsStr string         `json:"ids_str"`
	}
	if r.Body == nil || json.NewDecoder(r.Body).Decode(&payload) != nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请求格式错误或 ID 列表无效")
	}
	if len(payload.IDs) > 0 {
		out := make([]int64, 0, len(payload.IDs))
		for _, id := range payload.IDs {
			if id.Int64() <= 0 {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "ID 必须为正整数")
			}
			out = append(out, id.Int64())
		}
		return out, nil
	}
	if payload.IDsStr != "" {
		return splitIDString(payload.IDsStr)
	}
	return nil, xerr.NewCodeError(xerr.RequestParamError, "ID 列表不能为空")
}

func splitIDString(raw string) ([]int64, error) {
	parts := strings.Split(raw, ",")
	out := make([]int64, 0, len(parts))
	for _, p := range parts {
		v, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
		if err != nil || v <= 0 {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "ID 必须为有效的正整数")
		}
		out = append(out, v)
	}
	return out, nil
}
