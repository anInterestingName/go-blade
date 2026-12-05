// Package handler 将充值优惠码批次 CSV 流式导出及试算服务端字段注入接入统一网关。
package handler

import (
	"context"
	"net/http"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
)

const commercePromoSettingsPath = "/blade-commerce/promo/settings"

// beforeInvokePreviewRechargePromo 在调用 PreviewRechargePromo 前由网关注入可信来源 IP，拒绝客户端伪造。
func beforeInvokePreviewRechargePromo(s *svc.ServiceContext) func(context.Context, *http.Request, *v1.PreviewRechargePromoRequest) error {
	return func(_ context.Context, r *http.Request, req *v1.PreviewRechargePromoRequest) error {
		if req == nil || r == nil {
			return nil
		}
		var trusted []string
		if s != nil {
			trusted = s.Config.TrustedProxyCIDRs
		}
		req.ClientIp = emailClientIP(r, trusted)
		return nil
	}
}

// handleExportPromoBatchCodes 实现优惠码批次 CSV 流式下载（严格白名单查询参数、无缓存、不记录码正文）。
func handleExportPromoBatchCodes(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		w.Header().Set("Cache-Control", "no-store")
		if err := commerceQuery(r, "batch_id"); err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		batchID := r.URL.Query().Get("batch_id")
		if !isPositiveDecimalInt(batchID) {
			response.ResultResponse(ctx, w, nil, commerceInvalid())
			return
		}
		if s == nil || isClientNil(s.CommercePromoClient) {
			response.ResultResponse(ctx, w, nil, xerr.NewCode(xerr.CommerceUnavailable))
			return
		}
		auditlog.SetOperationMetadata(ctx, batchID, "")

		callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		out, err := s.CommercePromoClient.ExportPromoBatchCodes(callCtx, &v1.ExportPromoBatchCodesRequest{
			BatchId: batchID,
		}, rpc.WithoutRetry())
		if err != nil {
			if rpc.IsOutboundPolicyError(err) {
				response.ReportServerError(ctx, "rpc_outbound_policy_denied", err)
				response.ResultResponse(ctx, w, nil, xerr.NewCode(xerr.ServiceUnavailable))
				return
			}
			response.ResultResponse(ctx, w, nil, paymentSafeError(err))
			return
		}
		if out == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCode(xerr.CommerceUnavailable))
			return
		}

		contentType := strings.TrimSpace(out.GetContentType())
		if contentType == "" || strings.ContainsAny(contentType, "\r\n") {
			contentType = "text/csv; charset=utf-8"
		}
		filename := sanitizePromoExportFilename(out.GetFilename(), batchID)
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(out.GetContent())
	}
}

func sanitizePromoExportFilename(raw, batchID string) string {
	var b strings.Builder
	for _, ch := range strings.TrimSpace(raw) {
		switch {
		case ch >= 'a' && ch <= 'z',
			ch >= 'A' && ch <= 'Z',
			ch >= '0' && ch <= '9',
			ch == '-', ch == '_', ch == '.':
			b.WriteRune(ch)
		}
	}
	name := strings.Trim(b.String(), ".")
	if name == "" {
		return "promo-codes-" + batchID + ".csv"
	}
	if !strings.HasSuffix(strings.ToLower(name), ".csv") {
		name += ".csv"
	}
	return name
}
