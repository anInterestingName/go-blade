// Package handler 实现Commerce严格HTTP边界、稳定请求号和安全错误转换。
package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/gateway"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type commerceStrictRequest struct{}

func (*commerceStrictRequest) strictJSON() {}

// commerceID 复用雪花ID编解码，零值按商城可空关联契约输出空字符串。
type commerceID snowflake.ID

func (id *commerceID) UnmarshalJSON(raw []byte) error {
	if string(raw) == `""` {
		*id = 0
		return nil
	}
	var value snowflake.ID
	if err := json.Unmarshal(raw, &value); err != nil || value < 0 {
		return commerceInvalid()
	}
	*id = commerceID(value)
	return nil
}
func (id commerceID) MarshalJSON() ([]byte, error) {
	if id == 0 {
		return []byte(`""`), nil
	}
	return json.Marshal(snowflake.ID(id))
}
func (id commerceID) raw() string {
	if id == 0 {
		return ""
	}
	return strconv.FormatInt(int64(id), 10)
}
func commerceViewID(raw string) commerceID {
	v, _ := strconv.ParseInt(raw, 10, 64)
	return commerceID(v)
}
func commerceSafeObject(raw string) string {
	if _, err := snowflake.ParseStrictID(raw); err == nil {
		return raw
	}
	return ""
}
func commerceInvalid() error {
	return xerr.NewCodeError(xerr.RequestParamError, "商城请求参数无效")
}

func isPositiveDecimalInt(raw string) bool {
	_, err := snowflake.ParseStrictID(raw)
	return err == nil
}

// unmarshalStrictStruct 对嵌套结构体元素执行与顶层一致的严格 JSON 校验。
func unmarshalStrictStruct(raw []byte, dst any) error {
	typ := reflect.TypeOf(dst)
	if typ == nil || typ.Kind() != reflect.Ptr || typ.Elem().Kind() != reflect.Struct {
		return commerceInvalid()
	}
	if !strictJSONObject(raw, typ.Elem()) {
		return commerceInvalid()
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return commerceInvalid()
	}
	var trailing any
	if dec.Decode(&trailing) != io.EOF {
		return commerceInvalid()
	}
	return nil
}

type commerceKeyContext struct{}

func commerceRequestID(ctx context.Context, body string) (string, error) {
	header, _ := ctx.Value(commerceKeyContext{}).(string)
	if body == "" {
		body = header
	}
	if header != "" && header != body {
		return "", commerceInvalid()
	}
	if len(body) < 16 || len(body) > 64 {
		return "", commerceInvalid()
	}
	for _, c := range body {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return "", commerceInvalid()
		}
	}
	return body, nil
}

func withCommerceIdempotencyHeader(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		keys := r.Header.Values("Idempotency-Key")
		if len(keys) > 1 || r.Header.Get("Blade-Idempotent-Token") != "" {
			response.ResultResponse(r.Context(), w, nil, commerceInvalid())
			return
		}
		ctx := context.WithValue(r.Context(), commerceKeyContext{}, r.Header.Get("Idempotency-Key"))
		next(w, r.WithContext(ctx))
	}
}

func commerceQuery(r *http.Request, allowed ...string) error {
	q, err := parseCommerceQuery(r)
	if err != nil {
		return err
	}
	for name, values := range q {
		if len(values) != 1 {
			return commerceInvalid()
		}
		valid := false
		for _, key := range allowed {
			if key == name {
				valid = true
				break
			}
		}
		if !valid {
			return commerceInvalid()
		}
	}
	return nil
}
func parseCommerceQuery(r *http.Request) (url.Values, error) {
	q, e := url.ParseQuery(r.URL.RawQuery)
	if e != nil {
		return nil, commerceInvalid()
	}
	return q, nil
}

func commerceQueryInt(r *http.Request, key string, fallback int32) (int32, error) {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback, nil
	}
	n, e := strconv.ParseInt(raw, 10, 32)
	if e != nil || strconv.FormatInt(n, 10) != raw {
		return 0, commerceInvalid()
	}
	return int32(n), nil
}

func commerceQueryBool(r *http.Request, key string) (bool, error) {
	raw := r.URL.Query().Get(key)
	switch raw {
	case "", "false", "0":
		return false, nil
	case "true", "1":
		return true, nil
	default:
		return false, commerceInvalid()
	}
}

func commerceSafeError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if ok {
		if code, _, biz := xerr.ParseGrpcBizError(st.Message()); biz && code >= xerr.CommerceUnavailable && code <= xerr.CommerceVPNCancelTooLate {
			return xerr.NewCodeError(code, xerr.MapErrMsg(code))
		}
		switch st.Code() {
		case codes.InvalidArgument:
			return commerceInvalid()
		case codes.Unauthenticated:
			return xerr.NewCodeError(401, "身份已失效")
		case codes.PermissionDenied:
			return xerr.NewCodeError(403, "无操作权限或数据不可访问")
		case codes.NotFound:
			return xerr.NewCodeError(xerr.CommerceNotFound, xerr.MapErrMsg(xerr.CommerceNotFound))
		}
	}
	return xerr.NewCodeError(xerr.CommerceUnavailable, xerr.MapErrMsg(xerr.CommerceUnavailable))
}

func commerceCall[Req, Resp any](call func(context.Context, *Req, ...grpc.CallOption) (*Resp, error)) func(context.Context, *Req, ...grpc.CallOption) (*Resp, error) {
	return func(ctx context.Context, in *Req, opts ...grpc.CallOption) (*Resp, error) {
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		out, err := call(ctx, in, opts...)
		if err == nil && out == nil {
			err = status.Error(codes.Unavailable, "empty upstream")
		}
		if rpc.IsOutboundPolicyError(err) {
			response.ReportServerError(ctx, "rpc_outbound_policy_denied", err)
			return nil, xerr.NewCode(xerr.ServiceUnavailable)
		}
		return out, commerceSafeError(err)
	}
}

func beforeInvokeCancelMyVPNOrder(ctx context.Context, r *http.Request, req *v1.CancelMyVPNOrderRequest) error {
	if req == nil || r == nil {
		return nil
	}
	if commerceSafeObject(req.GetOrderId()) == "" {
		return gateway.NewHTTPStatusError(http.StatusBadRequest, commerceInvalid())
	}
	if len(r.Header.Values(pkgmiddleware.HeaderBladeIdempotentToken)) > 0 {
		return gateway.NewHTTPStatusError(http.StatusBadRequest, commerceInvalid())
	}
	keys := r.Header.Values(pkgmiddleware.HeaderIdempotencyKey)
	if len(keys) > 1 {
		return gateway.NewHTTPStatusError(http.StatusBadRequest, commerceInvalid())
	}
	headerKey := ""
	if len(keys) == 1 {
		headerKey = strings.TrimSpace(keys[0])
		if headerKey == "" {
			return gateway.NewHTTPStatusError(http.StatusBadRequest, commerceInvalid())
		}
	}
	bodyKey := req.GetRequestId()
	if bodyKey == "" {
		bodyKey = headerKey
	}
	if headerKey != "" && headerKey != bodyKey {
		return gateway.NewHTTPStatusError(http.StatusBadRequest, commerceInvalid())
	}
	if bodyKey != "" {
		safeReqID := rechargeSafeRequestID(bodyKey)
		if safeReqID == "" {
			return gateway.NewHTTPStatusError(http.StatusBadRequest, commerceInvalid())
		}
		req.RequestId = safeReqID
	}
	auditlog.SetOperationMetadata(ctx, commerceSafeObject(req.GetOrderId()), req.GetRequestId())
	return nil
}
