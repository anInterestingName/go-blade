// Package handler 将充值收银台和订单查询接入统一网关。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type checkoutRechargeInput struct {
	commerceStrictRequest
	PricingMode       string `json:"pricing_mode"`
	PackageID         string `json:"package_id"`
	PackageRevision   string `json:"package_revision"`
	AmountFen         string `json:"amount_fen"`
	PolicyRevision    string `json:"policy_revision"`
	ExpectedPoints    string `json:"expected_points"`
	Method            string `json:"method"`
	Terminal          string `json:"terminal"`
	RequestID         string `json:"request_id"`
	PromoCode         string `json:"promo_code"`
	ExpectedAmountFen string `json:"expected_amount_fen"`
}

type refundRechargeInput struct {
	commerceStrictRequest
	RechargeID string `json:"recharge_id"`
	RequestID  string `json:"request_id"`
	Reason     string `json:"reason"`
}

type applyMyRefundInput struct {
	commerceStrictRequest
	RechargeID string `json:"recharge_id"`
	RequestID  string `json:"request_id"`
	Reason     string `json:"reason"`
}

type rechargeClientIPContext struct{}

func handleCheckoutRecharge(s *svc.ServiceContext) http.HandlerFunc {
	checkout := paymentSettingsWrite(s, func(ctx context.Context, in *checkoutRechargeInput) (*v1.CheckoutRechargeRequest, error) {
		requestID, err := rechargeRequestID(ctx, in.RequestID)
		if err != nil {
			return nil, err
		}
		rawPromo := strings.TrimSpace(in.PromoCode)
		if in.PromoCode != "" && rawPromo == "" {
			return nil, commerceInvalid()
		}
		hasPromo := rawPromo != ""
		if hasPromo {
			if len(rawPromo) > 64 || !isPositiveDecimalInt(in.ExpectedAmountFen) || !isPositiveDecimalInt(in.ExpectedPoints) {
				return nil, commerceInvalid()
			}
		} else if in.ExpectedAmountFen != "" {
			return nil, commerceInvalid()
		}
		mode := in.PricingMode
		if mode == "" {
			mode = "PACKAGE"
		}
		switch mode {
		case "PACKAGE":
			if in.AmountFen != "" || in.PolicyRevision != "" || (!hasPromo && in.ExpectedPoints != "") {
				return nil, commerceInvalid()
			}
		case "CUSTOM":
			if in.PackageID != "" || in.PackageRevision != "" || in.AmountFen == "" || in.PolicyRevision == "" || in.ExpectedPoints == "" {
				return nil, commerceInvalid()
			}
		default:
			return nil, commerceInvalid()
		}
		auditlog.SetOperationMetadata(ctx, "", requestID)
		ip, _ := ctx.Value(rechargeClientIPContext{}).(string)
		return &v1.CheckoutRechargeRequest{
			PackageId:         in.PackageID,
			PackageRevision:   in.PackageRevision,
			Method:            in.Method,
			Terminal:          in.Terminal,
			RequestId:         requestID,
			ClientIp:          ip,
			PricingMode:       in.PricingMode,
			AmountFen:         in.AmountFen,
			PolicyRevision:    in.PolicyRevision,
			ExpectedPoints:    in.ExpectedPoints,
			PromoCode:         rawPromo,
			ExpectedAmountFen: in.ExpectedAmountFen,
		}, nil
	}, func(client v1.CommercePaymentServiceClient, ctx context.Context, req *v1.CheckoutRechargeRequest, opts ...grpc.CallOption) (*v1.RechargeCheckout, error) {
		out, err := client.CheckoutRecharge(ctx, req, opts...)
		if rechargeID := commerceSafeObject(out.GetOrder().GetId()); rechargeID != "" {
			auditlog.SetOperationMetadata(ctx, rechargeID, rechargeSafeRequestID(req.GetRequestId()))
		}
		return out, err
	}, checkoutRechargeView)
	return withCommerceIdempotencyHeader(func(w http.ResponseWriter, r *http.Request) {
		ip := emailClientIP(r, s.Config.TrustedProxyCIDRs)
		checkout(w, r.WithContext(context.WithValue(r.Context(), rechargeClientIPContext{}, ip)))
	})
}

func handleRefundRecharge(s *svc.ServiceContext) http.HandlerFunc {
	refund := paymentSettingsWrite(s, func(ctx context.Context, in *refundRechargeInput) (*v1.RefundRechargeRequest, error) {
		requestID, err := rechargeRequestID(ctx, in.RequestID)
		if err != nil {
			return nil, err
		}
		auditlog.SetOperationMetadata(ctx, commerceSafeObject(in.RechargeID), requestID)
		return &v1.RefundRechargeRequest{RechargeId: in.RechargeID, RequestId: requestID, Reason: in.Reason}, nil
	}, func(client v1.CommercePaymentServiceClient, ctx context.Context, req *v1.RefundRechargeRequest, opts ...grpc.CallOption) (*v1.RechargeRefund, error) {
		out, err := client.RefundRecharge(ctx, req, opts...)
		rechargeID := commerceSafeObject(out.GetRechargeId())
		if rechargeID == "" {
			rechargeID = commerceSafeObject(req.GetRechargeId())
		}
		refundID := commerceSafeObject(out.GetId())
		objectID := rechargeID
		if refundID != "" {
			if objectID != "" {
				objectID = objectID + "/" + refundID
			} else {
				objectID = refundID
			}
		}
		auditlog.SetOperationMetadata(ctx, objectID, rechargeSafeRequestID(req.GetRequestId()))
		return out, err
	}, paymentOperationView[*v1.RechargeRefund])
	return withCommerceIdempotencyHeader(refund)
}

func handleApplyMyRefund(s *svc.ServiceContext) http.HandlerFunc {
	apply := paymentSettingsWrite(s, func(ctx context.Context, in *applyMyRefundInput) (*v1.ApplyMyRefundRequest, error) {
		if commerceSafeObject(in.RechargeID) == "" || strings.TrimSpace(in.Reason) == "" {
			return nil, commerceInvalid()
		}
		requestID, err := rechargeRequestID(ctx, in.RequestID)
		if err != nil {
			return nil, err
		}
		auditlog.SetOperationMetadata(ctx, commerceSafeObject(in.RechargeID), requestID)
		return &v1.ApplyMyRefundRequest{RechargeId: in.RechargeID, RequestId: requestID, Reason: in.Reason}, nil
	}, func(client v1.CommercePaymentServiceClient, ctx context.Context, req *v1.ApplyMyRefundRequest, opts ...grpc.CallOption) (*v1.UserRefundTicket, error) {
		out, err := client.ApplyMyRefund(ctx, req, opts...)
		rechargeID := commerceSafeObject(req.GetRechargeId())
		ticketID := commerceSafeObject(out.GetId())
		objectID := rechargeID
		if ticketID != "" {
			if objectID != "" {
				objectID = objectID + "/" + ticketID
			} else {
				objectID = ticketID
			}
		}
		auditlog.SetOperationMetadata(ctx, objectID, rechargeSafeRequestID(req.GetRequestId()))
		return out, err
	}, paymentOperationView[*v1.UserRefundTicket])
	return withCommerceIdempotencyHeader(apply)
}

func rechargeRequestID(ctx context.Context, body string) (string, error) {
	header, _ := ctx.Value(commerceKeyContext{}).(string)
	if body == "" {
		body = header
	}
	if header != "" && header != body {
		return "", commerceInvalid()
	}
	safe := rechargeSafeRequestID(body)
	if safe == "" {
		return "", commerceInvalid()
	}
	return safe, nil
}

func rechargeSafeRequestID(raw string) string {
	if len(raw) < 16 || len(raw) > 128 {
		return ""
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return ""
		}
	}
	return raw
}

func checkoutRechargeView(r *v1.RechargeCheckout) json.RawMessage {
	return paymentView(r)
}

func paymentOperationView[T proto.Message](r T) json.RawMessage {
	return paymentView(r)
}
