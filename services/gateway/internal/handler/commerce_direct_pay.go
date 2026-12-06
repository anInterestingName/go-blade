// Package handler 将商品在线直付下单的服务端来源 IP、幂等键与审计元数据注入接入统一网关。
package handler

import (
	"context"
	"net/http"
	"strings"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/gateway"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/services/gateway/internal/svc"
)

// beforeInvokeCheckoutDirectPurchase 在调用 CheckoutDirectPurchase 前统一校验幂等请求号并注入可信来源 IP。
func beforeInvokeCheckoutDirectPurchase(s *svc.ServiceContext) func(context.Context, *http.Request, *v1.CheckoutDirectPurchaseRequest) error {
	return func(ctx context.Context, r *http.Request, req *v1.CheckoutDirectPurchaseRequest) error {
		if req == nil || r == nil {
			return nil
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
		safeReqID := rechargeSafeRequestID(bodyKey)
		if safeReqID == "" {
			return gateway.NewHTTPStatusError(http.StatusBadRequest, commerceInvalid())
		}
		req.RequestId = safeReqID
		auditlog.SetOperationMetadata(ctx, commerceSafeObject(req.GetSkuId()), safeReqID)

		var trusted []string
		if s != nil {
			trusted = s.Config.TrustedProxyCIDRs
		}
		req.ClientIp = emailClientIP(r, trusted)
		return nil
	}
}
