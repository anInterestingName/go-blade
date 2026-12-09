// Package server 暴露经实时授权的商城支付与充值设置 RPC。
package server

import (
	"context"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/order"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PaymentServer 在支付服务方法上复用商城统一授权。
type PaymentServer struct {
	v1.UnimplementedCommercePaymentServiceServer
	commerce      *Server
	configuration configuration.Service
	recharge      recharge.Service
}

// NewPaymentServer 组合统一商城授权及支付设置域。
func NewPaymentServer(commerce *Server, service recharge.Service) *PaymentServer {
	return &PaymentServer{commerce: commerce, configuration: service.Configuration, recharge: service}
}

// GetPaymentSettings 实时校验当前租户的精确查看权限。
func (s *PaymentServer) GetPaymentSettings(ctx context.Context, _ *v1.Empty) (*v1.PaymentSettings, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.GetPaymentSettings(ctx)
	return result, domain.PublicError(err)
}

// SavePaymentSettings 实时校验租户的精确编辑权限并保存总开关。
func (s *PaymentServer) SavePaymentSettings(ctx context.Context, req *v1.SavePaymentSettingsRequest) (*v1.PaymentSettings, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.SavePaymentSettings(ctx, req)
	return result, domain.PublicError(err)
}

// SavePaymentMerchant 实时校验精确权限并保存租户商户。
func (s *PaymentServer) SavePaymentMerchant(ctx context.Context, req *v1.SavePaymentMerchantRequest) (*v1.PaymentMerchant, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.SavePaymentMerchant(ctx, req)
	return result, domain.PublicError(err)
}

// DeletePaymentMerchant 实时校验精确权限并删除尚未产生交易且未启用绑定的租户商户。
func (s *PaymentServer) DeletePaymentMerchant(ctx context.Context, req *v1.DeletePaymentMerchantRequest) (*v1.DeletePaymentMerchantReply, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.DeletePaymentMerchant(ctx, req)
	return result, domain.PublicError(err)
}

// ReplacePaymentCredential 实时校验精确权限并追加加密凭据。
func (s *PaymentServer) ReplacePaymentCredential(ctx context.Context, req *v1.ReplacePaymentCredentialRequest) (*v1.PaymentMerchant, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.ReplacePaymentCredential(ctx, req)
	return result, domain.PublicError(err)
}

// SavePaymentBinding 实时校验精确权限并保存当前租户支付方式绑定。
func (s *PaymentServer) SavePaymentBinding(ctx context.Context, req *v1.SavePaymentBindingRequest) (*v1.PaymentBinding, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.SavePaymentBinding(ctx, req)
	return result, domain.PublicError(err)
}

// ReorderPaymentMethods 实时校验精确权限并在单事务内原子重排统一支付方式展示顺序。
func (s *PaymentServer) ReorderPaymentMethods(ctx context.Context, req *v1.ReorderPaymentMethodsRequest) (*v1.ReorderPaymentMethodsReply, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.ReorderPaymentMethods(ctx, req)
	return result, domain.PublicError(err)
}

// SaveRechargePackage 实时校验精确权限并保存当前租户充值档位。
func (s *PaymentServer) SaveRechargePackage(ctx context.Context, req *v1.SaveRechargePackageRequest) (*v1.RechargePackage, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.SaveRechargePackage(ctx, req)
	return result, domain.PublicError(err)
}

// SaveCustomRechargePolicy 实时校验精确权限并保存当前租户自定义金额充值规则。
func (s *PaymentServer) SaveCustomRechargePolicy(ctx context.Context, req *v1.SaveCustomRechargePolicyRequest) (*v1.CustomRechargePolicy, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.SaveCustomRechargePolicy(ctx, req)
	return result, domain.PublicError(err)
}

// TestPaymentMerchant 实时校验精确编辑权限并对指定收款商户执行只读连通性诊断。
func (s *PaymentServer) TestPaymentMerchant(ctx context.Context, req *v1.IDRequest) (*v1.PaymentMerchantDiagnostic, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.DiagnoseMerchant(ctx, req.GetId())
	return result, domain.PublicError(err)
}

// ListRechargeOptions 实时校验买家本人权限并返回可购买的档位。
func (s *PaymentServer) ListRechargeOptions(ctx context.Context, req *v1.RechargeOptionsRequest) (*v1.RechargeOptions, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionMyRecharge, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.ListRechargeOptions(ctx, req)
	return result, domain.PublicError(err)
}

// GetDirectPayOptions 实时校验购买权限并返回当前租户直付可用性与排序后的支付方式。
func (s *PaymentServer) GetDirectPayOptions(ctx context.Context, req *v1.RechargeOptionsRequest) (*v1.DirectPayOptions, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionShopRedeem, "")
	if err != nil {
		return nil, err
	}
	result, err := s.configuration.ListDirectPayOptions(ctx, req)
	return result, domain.PublicError(err)
}

// CheckoutDirectPurchase 实时校验购买权限并创建商品直付或余额组合支付意图单。
func (s *PaymentServer) CheckoutDirectPurchase(ctx context.Context, req *v1.CheckoutDirectPurchaseRequest) (*v1.DirectPurchaseCheckout, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionShopRedeem, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.CheckoutDirectPurchaseWithCatalog(ctx, directCatalogAdapter{catalog: s.commerce.catalog}, req)
	if err != nil {
		return nil, domain.PublicError(err)
	}
	if result != nil && result.Intent != nil && result.Intent.IntentState == model.DirectPurchaseStateCompleted && result.Intent.OrderId != "" {
		detail, orderErr := s.commerce.order.Get(ctx, result.Intent.OrderId, true)
		if orderErr != nil {
			return nil, domain.PublicError(orderErr)
		}
		result.Order = detail
	}
	return result, nil
}

// ListMyDirectPurchases 查询当前买家的商品直付意图分页列表。
func (s *PaymentServer) ListMyDirectPurchases(ctx context.Context, req *v1.DirectPurchaseListRequest) (*v1.DirectPurchaseList, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionShopRedeem, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ListMyDirectPurchases(ctx, req)
	return result, domain.PublicError(err)
}

// GetMyDirectPurchase 查询当前买家的直付意图详情，已成交时同响应内联返回完整 OrderDetail。
func (s *PaymentServer) GetMyDirectPurchase(ctx context.Context, req *v1.IDRequest) (*v1.DirectPurchaseCheckout, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionShopRedeem, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.GetMyDirectPurchase(ctx, req.GetId())
	if err != nil {
		return nil, domain.PublicError(err)
	}
	if result != nil && result.Intent != nil && result.Intent.IntentState == model.DirectPurchaseStateCompleted && result.Intent.OrderId != "" {
		detail, orderErr := s.commerce.order.Get(ctx, result.Intent.OrderId, true)
		if orderErr != nil {
			return nil, domain.PublicError(orderErr)
		}
		result.Order = detail
	}
	return result, nil
}

// CancelMyDirectPurchase 取消当前买家尚未支付的商品直付意图单。
func (s *PaymentServer) CancelMyDirectPurchase(ctx context.Context, req *v1.CancelMyDirectPurchaseRequest) (*v1.DirectPurchase, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionShopRedeem, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.CancelMyDirectPurchase(ctx, req.GetId())
	return result, domain.PublicError(err)
}

type directCatalogAdapter struct {
	catalog catalog.Service
}

func (a directCatalogAdapter) VerifyDirectPurchase(ctx context.Context, s *domain.Session, skuID snowflake.ID, revision int64, quantity int32) (*recharge.DirectPurchaseVerification, error) {
	checked, err := a.catalog.VerifyPurchase(ctx, s, skuID, revision, quantity)
	if err != nil || checked == nil {
		return nil, err
	}
	out := &recharge.DirectPurchaseVerification{
		ProviderCode: checked.Binding.ProviderCode,
		Payload:      checked,
	}
	if checked.VPN != nil {
		out.HasVPN = true
		out.VPNReason = checked.VPN.GetReason()
		terms := checked.VPN.GetTerms()
		out.VPNAction = terms.GetAction()
		out.VPNVersionID = checked.Binding.VersionID
		direct := terms.GetDirectRenewal()
		downgrade := terms.GetDowngrade()
		upgrade := terms.GetUpgrade()
		out.VPNRequiresDigest = direct != nil || downgrade != nil || upgrade != nil
		if upgrade != nil {
			if subID, parseErr := domain.ID(upgrade.GetSourceSubscriptionId()); parseErr == nil {
				out.VPNSourceSubscriptionID = subID
			}
		} else if out.VPNReason == "" {
			out.VPNExpectedDigest = order.PurchaseConfirmation(s, checked)
		}
	}
	return out, nil
}

func (a directCatalogAdapter) RequireDirectSales(ctx context.Context, providerCode string) error {
	return a.catalog.Providers.RequireSales(ctx, providerCode)
}

func (a directCatalogAdapter) LockSaleableSKU(ctx context.Context, tx *domain.Session, skuID snowflake.ID, checked *recharge.DirectPurchaseVerification) (*model.Product, *model.SKU, error) {
	product, sku, err := catalog.Parent(ctx, tx, skuID, false)
	if err != nil {
		return nil, nil, err
	}
	if err := catalog.Saleable(ctx, tx, product, sku); err != nil {
		return nil, nil, err
	}
	if product.DeliveryType == model.DeliveryService {
		var vp *catalog.VerifiedPurchase
		if checked != nil {
			vp, _ = checked.Payload.(*catalog.VerifiedPurchase)
		}
		if err := catalog.CheckPurchase(ctx, tx, sku, vp); err != nil {
			return nil, nil, err
		}
	}
	return product, sku, nil
}

// CheckoutRecharge 提交当前买家的充值请求。
func (s *PaymentServer) CheckoutRecharge(ctx context.Context, req *v1.CheckoutRechargeRequest) (*v1.RechargeCheckout, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionMyRecharge, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.Checkout(ctx, req)
	return result, domain.PublicError(err)
}

// ListMyRecharges 查询当前买家的充值记录。
func (s *PaymentServer) ListMyRecharges(ctx context.Context, req *v1.RechargeListRequest) (*v1.RechargeList, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionMyRecharge, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ListMine(ctx, req)
	return result, domain.PublicError(err)
}

// GetMyRecharge 查询本人订单和未过期的支付指引。
func (s *PaymentServer) GetMyRecharge(ctx context.Context, req *v1.IDRequest) (*v1.RechargeCheckout, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionMyRecharge, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.GetMine(ctx, req.GetId())
	return result, domain.PublicError(err)
}

// CancelMyRecharge 取消当前买家未支付充值单并释放关联优惠码预占。
func (s *PaymentServer) CancelMyRecharge(ctx context.Context, req *v1.CancelMyRechargeRequest) (*v1.RechargeOrder, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionMyRecharge, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.CancelMine(ctx, req.GetRechargeId())
	return result, domain.PublicError(err)
}

// ListRecharges 按精确运营权限和可信数据范围查询充值记录。
func (s *PaymentServer) ListRecharges(ctx context.Context, req *v1.AdminRechargeListRequest) (*v1.AdminRechargeList, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionRechargeView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ListAdmin(ctx, req)
	if status.Code(err) == codes.Unavailable {
		return nil, err
	}
	return result, domain.PublicError(err)
}

// GetRecharge 按运营数据范围查看充值、买家和原商户。
func (s *PaymentServer) GetRecharge(ctx context.Context, req *v1.IDRequest) (*v1.AdminRechargeOrder, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionRechargeView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.GetAdmin(ctx, req.GetId())
	return result, domain.PublicError(err)
}

// NotifyPayment 接受经过内网身份校验的网关协议转发。
func (s *PaymentServer) NotifyPayment(ctx context.Context, req *v1.PaymentNotificationRequest) (*v1.PaymentNotificationReply, error) {
	if rpc.MachineCaller(ctx) != "gateway" || tenant.FromTenant(ctx) != s.configuration.Tenant {
		return nil, status.Error(codes.PermissionDenied, "支付通知需要同租户网关机器身份")
	}
	result, err := s.recharge.Notify(ctx, req)
	return result, domain.PublicError(err)
}

// RefundRecharge 校验整笔原路退款的动作和数据范围。
func (s *PaymentServer) RefundRecharge(ctx context.Context, req *v1.RefundRechargeRequest) (*v1.RechargeRefund, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionRechargeRefund, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.Refund(ctx, req)
	return result, domain.PublicError(err)
}

func (s *PaymentServer) authorizeMyRefund(ctx context.Context) (context.Context, bool, error) {
	authCtx, _, err := s.commerce.authorize(ctx, v1.PermissionMyRecharge, "")
	if err == nil {
		return authCtx, false, nil
	}
	if status.Code(err) != codes.PermissionDenied {
		return ctx, false, err
	}
	authCtx, _, redeemErr := s.commerce.authorize(ctx, v1.PermissionShopRedeem, "")
	if redeemErr != nil {
		return ctx, false, redeemErr
	}
	return authCtx, true, nil
}

// ApplyMyRefund 校验本人充值或直付购买权限后提交买家退款审核申请。
func (s *PaymentServer) ApplyMyRefund(ctx context.Context, req *v1.ApplyMyRefundRequest) (*v1.UserRefundTicket, error) {
	ctx, directOnly, err := s.authorizeMyRefund(ctx)
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ApplyMyRefundScoped(ctx, req, directOnly)
	if status.Code(err) == codes.PermissionDenied {
		return nil, err
	}
	return result, domain.PublicError(err)
}

// CancelMyRefund 校验本人充值或直付购买权限后撤销待审核的退款申请。
func (s *PaymentServer) CancelMyRefund(ctx context.Context, req *v1.CancelMyRefundRequest) (*v1.UserRefundTicket, error) {
	ctx, directOnly, err := s.authorizeMyRefund(ctx)
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.CancelMyRefundScoped(ctx, req, directOnly)
	if status.Code(err) == codes.PermissionDenied {
		return nil, err
	}
	return result, domain.PublicError(err)
}

// ListRefundReviews 校验充值查看或退款审批权限与数据范围后分页查询退款审核队列。
func (s *PaymentServer) ListRefundReviews(ctx context.Context, req *v1.RefundReviewListRequest) (*v1.RefundReviewList, error) {
	ctx, _, err := s.commerce.authorizeAny(ctx, "", v1.PermissionRechargeView, v1.PermissionRechargeRefund)
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ListRefundReviews(ctx, req)
	return result, domain.PublicError(err)
}

// GetRefundReviewContext 校验充值查看或退款审批权限与数据范围后返回一屏审核上下文。
func (s *PaymentServer) GetRefundReviewContext(ctx context.Context, req *v1.IDRequest) (*v1.RefundReviewContext, error) {
	ctx, _, err := s.commerce.authorizeAny(ctx, "", v1.PermissionRechargeView, v1.PermissionRechargeRefund)
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.GetRefundReviewContext(ctx, req.GetId())
	return result, domain.PublicError(err)
}

// ApproveRefundReview 校验退款审批权限与数据范围后审批通过待审退款单。
func (s *PaymentServer) ApproveRefundReview(ctx context.Context, req *v1.ApproveRefundReviewRequest) (*v1.RechargeRefund, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionRechargeRefund, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ApproveRefundReview(ctx, req)
	return result, domain.PublicError(err)
}

// RejectRefundReview 校验退款审批权限与数据范围后驳回待审退款单。
func (s *PaymentServer) RejectRefundReview(ctx context.Context, req *v1.RejectRefundReviewRequest) (*v1.RechargeRefund, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionRechargeRefund, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.RejectRefundReview(ctx, req)
	return result, domain.PublicError(err)
}

// ResolveManualRefund 校验退款审批权限与数据范围后对 MANUAL_CONFIRM 退款单执行人工核实结案。
func (s *PaymentServer) ResolveManualRefund(ctx context.Context, req *v1.ResolveManualRefundRequest) (*v1.RechargeRefund, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionRechargeRefund, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ResolveManualRefund(ctx, req)
	return result, domain.PublicError(err)
}

// ListRechargeDiscrepancies 校验资金差异查询的动作和数据范围。
func (s *PaymentServer) ListRechargeDiscrepancies(ctx context.Context, req *v1.RechargeDiscrepancyListRequest) (*v1.RechargeDiscrepancyList, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentReconcileView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ListDiscrepancies(ctx, req)
	return result, domain.PublicError(err)
}

// ResolveRechargeDiscrepancy 校验差异处理的动作和数据范围。
func (s *PaymentServer) ResolveRechargeDiscrepancy(ctx context.Context, req *v1.ResolveRechargeDiscrepancyRequest) (*v1.RechargeDiscrepancy, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPaymentReconcileResolve, "")
	if err != nil {
		return nil, err
	}
	result, err := s.recharge.ResolveDiscrepancy(ctx, req)
	return result, domain.PublicError(err)
}
