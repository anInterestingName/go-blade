// Package handler 提供支付配置和买家充值选项的严格 HTTP 到 gRPC 桥接。
package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const commercePaymentPath = "/blade-commerce/payment"
const commerceMyRechargePath = "/blade-commerce/me/recharge"

type paymentToggleInput struct {
	commerceStrictRequest
	Enabled           *bool                       `json:"enabled"`             // Enabled 是充值总开关。
	Revision          string                      `json:"revision"`            // Revision 是充值开关读取时的版本。
	Addresses         *paymentAddressInput        `json:"addresses"`           // Addresses 是通知源站与回跳地址配置。
	Scope             string                      `json:"scope"`               // Scope 为保存范围：RECHARGE、DIRECT_PAY、PLATFORM_POLICY 或 ADDRESSES。
	DirectPayEnabled  *bool                       `json:"direct_pay_enabled"`  // DirectPayEnabled 是商品在线直付总开关。
	DirectPayRevision string                      `json:"direct_pay_revision"` // DirectPayRevision 是直付开关读取时的版本。
	PlatformPolicy    *paymentPlatformPolicyInput `json:"platform_policy"`     // PlatformPolicy 是统一支付平台策略配置。
}

type paymentPlatformPolicyInput struct {
	BalancePayEnabled *bool  `json:"balance_pay_enabled"`
	BalancePaySort    *int32 `json:"balance_pay_sort"`
	ComboPayEnabled   *bool  `json:"combo_pay_enabled"`
	DefaultMethod     string `json:"default_method"`
	Revision          string `json:"revision"`
}

// UnmarshalJSON 对统一支付平台策略嵌套对象执行严格 JSON 校验，拒绝未知字段、大小写别名、重复键与 null 值。
func (p *paymentPlatformPolicyInput) UnmarshalJSON(raw []byte) error {
	type plainPlatformPolicyInput paymentPlatformPolicyInput
	var decoded plainPlatformPolicyInput
	if err := unmarshalStrictStruct(raw, &decoded); err != nil {
		return err
	}
	*p = paymentPlatformPolicyInput(decoded)
	return nil
}

type paymentAddressInput struct {
	NotifyOrigin string `json:"notify_origin"`
	ReturnURL    string `json:"return_url"`
	Revision     string `json:"revision"`
}

// UnmarshalJSON 对支付地址嵌套对象执行严格 JSON 校验，拒绝未知字段、大小写别名、重复键与 null 值。
func (a *paymentAddressInput) UnmarshalJSON(raw []byte) error {
	type plainAddressInput paymentAddressInput
	if !strictJSONObject(raw, reflect.TypeOf(plainAddressInput{})) {
		return commerceInvalid()
	}
	var decoded plainAddressInput
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return commerceInvalid()
	}
	*a = paymentAddressInput(decoded)
	return nil
}

type paymentBindingInput struct {
	commerceStrictRequest
	Method     string `json:"method"`      // Method 是绑定的支付方式。
	MerchantID string `json:"merchant_id"` // MerchantID 是商户标识。
	Enabled    *bool  `json:"enabled"`     // Enabled 是必填的启停状态。
	Revision   string `json:"revision"`    // Revision 是读取时的版本。
	Sort       *int32 `json:"sort"`        // Sort 是可选的展示排序，缺省按 0 处理。
}

type diagnosticCheckView struct {
	Code   string `json:"code"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

type paymentMerchantDiagnosticView struct {
	MerchantID string                `json:"merchant_id"`
	Channel    string                `json:"channel"`
	Healthy    bool                  `json:"healthy"`
	LatencyMS  int64                 `json:"latency_ms"`
	Checks     []diagnosticCheckView `json:"checks"`
}

func handleSavePaymentSettings(s *svc.ServiceContext) http.HandlerFunc {
	return paymentSettingsWrite(s, func(_ context.Context, in *paymentToggleInput) (*v1.SavePaymentSettingsRequest, error) {
		switch in.Scope {
		case "":
			if addr := in.Addresses; addr != nil {
				if in.Enabled != nil || in.Revision != "" || in.DirectPayEnabled != nil || in.DirectPayRevision != "" || in.PlatformPolicy != nil {
					return nil, commerceInvalid()
				}
				return &v1.SavePaymentSettingsRequest{Addresses: &v1.PaymentAddresses{NotifyOrigin: addr.NotifyOrigin, ReturnUrl: addr.ReturnURL, Revision: addr.Revision}}, nil
			}
			if in.Enabled == nil || in.DirectPayEnabled != nil || in.DirectPayRevision != "" || in.PlatformPolicy != nil {
				return nil, commerceInvalid()
			}
			return &v1.SavePaymentSettingsRequest{Enabled: *in.Enabled, Revision: in.Revision}, nil
		case "ADDRESSES":
			addr := in.Addresses
			if addr == nil || in.Enabled != nil || in.Revision != "" || in.DirectPayEnabled != nil || in.DirectPayRevision != "" || in.PlatformPolicy != nil {
				return nil, commerceInvalid()
			}
			return &v1.SavePaymentSettingsRequest{Scope: in.Scope, Addresses: &v1.PaymentAddresses{NotifyOrigin: addr.NotifyOrigin, ReturnUrl: addr.ReturnURL, Revision: addr.Revision}}, nil
		case "RECHARGE":
			if in.Enabled == nil || in.Addresses != nil || in.DirectPayEnabled != nil || in.DirectPayRevision != "" || in.PlatformPolicy != nil {
				return nil, commerceInvalid()
			}
			return &v1.SavePaymentSettingsRequest{Scope: in.Scope, Enabled: *in.Enabled, Revision: in.Revision}, nil
		case "DIRECT_PAY":
			if in.DirectPayEnabled == nil || in.Addresses != nil || in.Enabled != nil || in.Revision != "" || in.PlatformPolicy != nil {
				return nil, commerceInvalid()
			}
			return &v1.SavePaymentSettingsRequest{Scope: in.Scope, DirectPayEnabled: *in.DirectPayEnabled, DirectPayRevision: in.DirectPayRevision}, nil
		case "PLATFORM_POLICY":
			policy := in.PlatformPolicy
			if policy == nil || in.Addresses != nil || in.Enabled != nil || in.Revision != "" || in.DirectPayEnabled != nil || in.DirectPayRevision != "" {
				return nil, commerceInvalid()
			}
			if policy.BalancePayEnabled == nil || policy.BalancePaySort == nil || policy.ComboPayEnabled == nil || *policy.BalancePaySort < 0 {
				return nil, commerceInvalid()
			}
			return &v1.SavePaymentSettingsRequest{
				Scope: in.Scope,
				PlatformPolicy: &v1.PaymentPlatformPolicy{
					BalancePayEnabled: *policy.BalancePayEnabled,
					BalancePaySort:    *policy.BalancePaySort,
					ComboPayEnabled:   *policy.ComboPayEnabled,
					DefaultMethod:     policy.DefaultMethod,
					Revision:          policy.Revision,
				},
			}, nil
		default:
			return nil, commerceInvalid()
		}
	}, v1.CommercePaymentServiceClient.SavePaymentSettings, paymentView[*v1.PaymentSettings])
}

func handleSavePaymentBinding(s *svc.ServiceContext) http.HandlerFunc {
	return paymentSettingsWrite(s, func(ctx context.Context, in *paymentBindingInput) (*v1.SavePaymentBindingRequest, error) {
		if in.Enabled == nil {
			return nil, commerceInvalid()
		}
		var sortOrder int32
		if in.Sort != nil {
			if *in.Sort < 0 {
				return nil, commerceInvalid()
			}
			sortOrder = *in.Sort
		}
		auditlog.SetOperationMetadata(ctx, commerceSafeObject(in.MerchantID), "")
		return &v1.SavePaymentBindingRequest{Method: in.Method, MerchantId: in.MerchantID, Enabled: *in.Enabled, Revision: in.Revision, Sort: sortOrder}, nil
	}, v1.CommercePaymentServiceClient.SavePaymentBinding, paymentView[*v1.PaymentBinding])
}

func paymentSettingsCall[Req, Resp any](s *svc.ServiceContext,
	call func(v1.CommercePaymentServiceClient, context.Context, *Req, ...grpc.CallOption) (*Resp, error),
) func(context.Context, *Req, ...grpc.CallOption) (*Resp, error) {
	return func(ctx context.Context, req *Req, opts ...grpc.CallOption) (*Resp, error) {
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		out, err := call(s.CommercePaymentClient, ctx, req, opts...)
		if err == nil && out == nil {
			return nil, xerr.NewCode(xerr.CommerceUnavailable)
		}
		if rpc.IsOutboundPolicyError(err) {
			response.ReportServerError(ctx, "rpc_outbound_policy_denied", err)
			return nil, xerr.NewCode(xerr.ServiceUnavailable)
		}
		return out, paymentSafeError(err)
	}
}

func paymentSettingsWrite[HTTPReq, RPCReq, RPCResp any](s *svc.ServiceContext,
	convert func(context.Context, *HTTPReq) (*RPCReq, error),
	call func(v1.CommercePaymentServiceClient, context.Context, *RPCReq, ...grpc.CallOption) (*RPCResp, error),
	view func(*RPCResp) json.RawMessage,
) http.HandlerFunc {
	invoke := paymentSettingsCall(s, call)
	return HandleJSONToGRPC(func() any { return s.CommercePaymentClient }, "", convert,
		func(ctx context.Context, req *RPCReq, _ ...grpc.CallOption) (*RPCResp, error) {
			return invoke(ctx, req, rpc.WithoutRetry())
		}, view)
}

func paymentSafeError(err error) error {
	if err != nil {
		if code, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message()); ok {
			switch code {
			case xerr.SettingsConflict, xerr.SettingsUnavailable, xerr.RequestParamError, xerr.Forbidden, xerr.Unauthorized,
				xerr.CommerceRechargeUnavailable, xerr.CommercePromoUnavailable, xerr.CommercePromoInvalid,
				xerr.CommercePromoIneligible, xerr.CommercePromoExhausted, xerr.CommercePromoReserveLimit,
				xerr.CommercePromoRateLimited, xerr.CommerceRefundDisabled, xerr.CommerceUserRefundDisabled,
				xerr.CommerceRefundWindowExpired, xerr.CommerceRefundLimitReached, xerr.CommerceRefundAlreadyHandled,
				xerr.CommerceDirectPayUnavailable, xerr.CommerceBalanceSufficient, xerr.CommerceDirectPayAmountInvalid,
				xerr.CommerceDirectOrderRefundBlocked, xerr.CommerceBalancePayDisabled, xerr.CommerceComboPayDisabled:
				return xerr.NewCode(code)
			}
		}
	}
	return commerceSafeError(err)
}

func paymentView[T proto.Message](r T) json.RawMessage {
	// 响应消息只有可公开字段，保留 false、0 及空列表。
	raw, _ := (protojson.MarshalOptions{UseProtoNames: true, EmitDefaultValues: true}).Marshal(r)
	return raw
}

func paymentDiagnosticView(r *v1.PaymentMerchantDiagnostic) json.RawMessage {
	checks := make([]diagnosticCheckView, 0, len(r.GetChecks()))
	for _, c := range r.GetChecks() {
		checks = append(checks, diagnosticCheckView{
			Code:   c.GetCode(),
			OK:     c.GetOk(),
			Detail: c.GetDetail(),
		})
	}
	raw, _ := json.Marshal(paymentMerchantDiagnosticView{
		MerchantID: r.GetMerchantId(),
		Channel:    r.GetChannel(),
		Healthy:    r.GetHealthy(),
		LatencyMS:  r.GetLatencyMs(),
		Checks:     checks,
	})
	return raw
}
