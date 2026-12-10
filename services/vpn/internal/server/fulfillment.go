// Package server 实现 VPN 业务和内网履约服务。
package server

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
)

// BuyerLookup 提供 System 对商城买家账户的实时查询。
type BuyerLookup interface {
	// GetUser 按买家 ID 读取租户、部门和账号状态。
	GetUser(context.Context, *systemv1.GetUserRequest, ...grpc.CallOption) (*systemv1.GetUserResponse, error)
}

type fulfillmentBackend struct {
	v1.UnimplementedFulfillmentServiceServer
	vpn    *Server
	buyers BuyerLookup
}

const commerceFulfillmentDisabled = "commerce_fulfillment_disabled"

func (f *fulfillmentBackend) commerceFulfillmentEnabled(ctx context.Context) (bool, error) {
	if f.vpn.settings == nil {
		return false, status.Error(codes.Unavailable, "VPN 商城履约设置未就绪")
	}
	res, err := f.vpn.settings.GetServiceBool(ctx, vpnv1.CommerceFulfillmentEnabled, settings.ReadAuthoritative)
	if err != nil {
		vpnSettingsLogger.Error(ctx, "读取 VPN 商城履约受管设置失败",
			logger.Event("vpn.settings.read_failed"),
			logger.String("setting_key", vpnv1.KeyCommerceFulfillmentEnabled),
			logger.String(logger.FieldTenantID, tenant.FromTenant(ctx)),
			logger.Err(err),
		)
		return false, status.Error(codes.Unavailable, "VPN 商城履约设置暂不可读取")
	}
	return res.Value, nil
}

// NewFulfillment 装配使用统一机器 JWT 身份校验的 VPN 商城履约模块。
func NewFulfillment(vpn *Server, buyers BuyerLookup, tenants []string) *fulfillment.ProviderServer {
	return fulfillment.NewProviderServer(&fulfillmentBackend{vpn: vpn, buyers: buyers}, tenants)
}

func (f *fulfillmentBackend) checkAvailable() error {
	if !f.vpn.subscriptionEnabled() {
		return status.Error(codes.Unavailable, "VPN 订阅开通未启用")
	}
	return nil
}

func versionDescription(row catalogVersion) *v1.EntitlementVersion {
	quota := "不限流量"
	if row.QuotaBytes > 0 {
		quota = fmt.Sprintf("%d 字节", row.QuotaBytes)
	}
	return &v1.EntitlementVersion{
		VersionId: strconv.FormatInt(row.ID.Int64(), 10), Title: row.Name, MaxQuantity: 1, Tier: row.Tier,
		DisplayItems: []*v1.DisplayItem{{Label: "期限", Value: fmt.Sprintf("%d 天", row.DurationDays)}, {Label: "流量", Value: quota}},
	}
}

func commerceVersionRows(db *gorm.DB, tid string) *gorm.DB {
	rows := db.Table("blade_vpn_plan_version AS v").
		Joins("JOIN blade_vpn_plan AS p ON p.id = v.plan_id AND p.tenant_id = v.tenant_id AND p.is_deleted = 0")
	return exactVPNTenant(rows, "v.tenant_id", tid).
		Where("v.published_at IS NOT NULL AND p.status = ?", planPublished).
		Where("p.id IN (?)", provisionableBindings(db, tid).Where("b.plan_id = p.id").
			Select("b.plan_id").Group("b.plan_id").
			Having("COUNT(*) = 1 OR SUM(CASE WHEN h.id = p.default_panel_id THEN 1 ELSE 0 END) > 0"))
}

// ListEntitlementVersions 分页列出当前租户可由商城自动路由的套餐版本。
func (f *fulfillmentBackend) ListEntitlementVersions(ctx context.Context, req *v1.ListEntitlementVersionsRequest) (*v1.ListEntitlementVersionsResponse, error) {
	if err := f.checkAvailable(); err != nil {
		return nil, err
	}
	current, size := req.GetCurrent(), req.GetSize()
	out := &v1.ListEntitlementVersionsResponse{Current: current, Size: size}
	var versions []catalogVersion
	err := f.vpn.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := commerceVersionRows(tx, tenant.FromTenant(ctx))
		if err := query.Count(&out.Total).Error; err != nil {
			return err
		}
		return query.Select("v.*").Order("v.id DESC").Offset(int(int64(current-1) * int64(size))).Limit(int(size)).Scan(&versions).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "VPN 权益版本暂不可查询")
	}
	for _, version := range versions {
		out.Records = append(out.Records, versionDescription(version))
	}
	return out, nil
}

// GetEntitlementVersion 精确核验不可变套餐版本及当前开通资格。
func (f *fulfillmentBackend) GetEntitlementVersion(ctx context.Context, req *v1.GetEntitlementVersionRequest) (*v1.EntitlementVersion, error) {
	if err := f.checkAvailable(); err != nil {
		return nil, err
	}
	if req.GetPurpose() != v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_DRAFT_BINDING {
		enabled, err := f.commerceFulfillmentEnabled(ctx)
		if err != nil {
			return nil, err
		}
		if !enabled {
			return nil, status.Error(codes.FailedPrecondition, "当前租户已暂停接收新的商城履约")
		}
	}
	tid, id := tenant.FromTenant(ctx), fulfillment.ParseID(req.GetVersionId())
	var row catalogVersion
	err := f.vpn.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		err := exactVPNTenant(tx, "tenant_id", tid).Where("id = ? AND published_at IS NOT NULL", id).Take(&row).Error
		if err != nil {
			return err
		}
		var count int64
		if err := commerceVersionRows(tx, tid).Where("v.id = ?", id).Count(&count).Error; err != nil {
			return err
		}
		if count != 1 {
			return status.Error(codes.FailedPrecondition, "权益版本当前无法自动开通")
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, planDBError(err)
	}
	return versionDescription(row), nil
}

// PreviewPurchase 在只读快照中核验指定买家的购买资格。
func (f *fulfillmentBackend) PreviewPurchase(ctx context.Context, req *v1.PreviewPurchaseRequest) (*v1.PurchasePreview, error) {
	if err := f.checkAvailable(); err != nil {
		return nil, err
	}
	version := snowflake.ID(fulfillment.ParseID(req.GetVersionId()))
	if req.GetQuantity() != 1 || version == 0 {
		return nil, status.Error(codes.InvalidArgument, "VPN 权益版本或购买数量无效")
	}
	enabled, err := f.commerceFulfillmentEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return &v1.PurchasePreview{Reason: commerceFulfillmentDisabled}, nil
	}
	buyer := snowflake.ID(fulfillment.ParseID(req.GetBuyerId()))
	if _, reason, err := f.purchaseBuyer(ctx, buyer); err != nil {
		return nil, err
	} else if reason != "" {
		return nil, status.Error(codes.PermissionDenied, "买家不在授权租户内或不可购买")
	}
	var out *v1.PurchasePreview
	var row subscription
	var sourceCycle subscription
	err = f.vpn.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		row = subscription{OwnerUserID: buyer, VersionID: version, ProductID: snowflake.ID(fulfillment.ParseID(req.GetProductId()))}
		versionRow, failure, err := f.vpn.prepareSubscription(ctx, tx, &row, false)
		if err != nil {
			return err
		}
		row.PlanID, row.PlanTier, row.DurationDays = versionRow.PlanID, versionRow.Tier, versionRow.DurationDays
		out, sourceCycle, err = evaluateCommercePeriod(ctx, tx, row, failure, time.Now().UTC())
		if err == nil && versionRow.PublishedAt != nil {
			out.Version, out.DurationDays, out.QuotaBytes = versionDescription(versionRow), versionRow.DurationDays, versionRow.QuotaBytes
		}
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, planDBError(err)
	}
	if up := out.GetTerms().GetUpgrade(); up != nil {
		remoteCtx, cancel := accountSnapshotContext(ctx)
		defer cancel()
		usedBytes, ok := f.vpn.livePeriodUsage(remoteCtx, row, sourceCycle)
		if !ok {
			return &v1.PurchasePreview{
				Reason:          "usage_unavailable",
				CommittedUntil:  out.CommittedUntil,
				Version:         out.Version,
				DurationDays:    out.DurationDays,
				QuotaBytes:      out.QuotaBytes,
				TargetTier:      out.TargetTier,
				CurrentTier:     out.CurrentTier,
				CurrentPlanName: out.CurrentPlanName,
			}, nil
		}
		up.SourceUsedBytes = usedBytes
		up.PreviewedAt = time.Now().Unix()
	}
	return out, nil
}

// PreviewPurchaseBatch 在只读快照中批量核验指定买家的购买资格。
func (f *fulfillmentBackend) PreviewPurchaseBatch(ctx context.Context, req *v1.PreviewPurchaseBatchRequest) (*v1.PreviewPurchaseBatchResponse, error) {
	if err := f.checkAvailable(); err != nil {
		return nil, err
	}
	results := make([]*v1.PreviewPurchaseBatchResult, 0, len(req.GetItems()))
	for _, item := range req.GetItems() {
		preview, err := f.PreviewPurchase(ctx, &v1.PreviewPurchaseRequest{
			BuyerId:   req.GetBuyerId(),
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Quantity:  item.GetQuantity(),
		})
		if err != nil {
			if status.Code(err) == codes.NotFound || status.Code(err) == codes.FailedPrecondition {
				results = append(results, &v1.PreviewPurchaseBatchResult{
					ProductId: item.GetProductId(),
					VersionId: item.GetVersionId(),
					Reason:    "version_unavailable",
					Eligible:  false,
				})
				continue
			}
			return nil, err
		}
		reason := preview.GetReason()
		results = append(results, &v1.PreviewPurchaseBatchResult{
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Preview:   preview,
			Reason:    reason,
			Eligible:  reason == "",
		})
	}
	return &v1.PreviewPurchaseBatchResponse{Results: results}, nil
}

func (f *fulfillmentBackend) purchaseBuyer(ctx context.Context, buyer snowflake.ID) (snowflake.ID, string, error) {
	if buyer == 0 {
		return 0, "buyer_unavailable", nil
	}
	if f.buyers == nil {
		return 0, "", status.Error(codes.Unavailable, "买家归属暂不可核验")
	}
	user, err := f.buyers.GetUser(ctx, &systemv1.GetUserRequest{UserId: buyer.Int64(), IdentityOnly: true})
	switch status.Code(err) {
	case codes.OK:
		target := user.GetUser()
		if target.GetTenantId() == tenant.FromTenant(ctx) && target.GetId() == buyer.Int64() && target.GetStatus() == 1 {
			return snowflake.ID(target.GetDeptId()), "", nil
		}
	case codes.NotFound, codes.PermissionDenied:
	default:
		return 0, "", status.Error(codes.Unavailable, "买家归属暂不可核验")
	}
	return 0, "buyer_unavailable", nil
}

// SubmitFulfillment 核验买家并按固定履约 ID 受理商城开通或续期。
func (f *fulfillmentBackend) SubmitFulfillment(ctx context.Context, req *v1.SubmitFulfillmentRequest) (*v1.FulfillmentResult, error) {
	if err := f.checkAvailable(); err != nil {
		return nil, err
	}
	buyer := snowflake.ID(fulfillment.ParseID(req.GetBuyerId()))
	order := snowflake.ID(fulfillment.ParseID(req.GetOrderId()))
	version := snowflake.ID(fulfillment.ParseID(req.GetVersionId()))
	if version == 0 {
		return nil, status.Error(codes.InvalidArgument, "VPN 权益版本标识无效")
	}
	request := subscription{
		Source: subscriptionCommerce, RequestID: req.GetFulfillmentId(), OrderID: order, OwnerUserID: buyer, VersionID: version,
		ProductID: snowflake.ID(fulfillment.ParseID(req.GetProductId())),
	}
	if request.ProductID != 0 {
		snapshot, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "无法保存成交约定")
		}
		request.RequestDigest = fmt.Sprintf("%x", sha256.Sum256(snapshot))
	}
	replay := func() (*v1.FulfillmentResult, error) {
		row, err := subscriptionRequest(ctx, f.vpn.db, request)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, planDBError(err)
		}
		if req.GetQuantity() != 1 {
			return nil, status.Error(codes.AlreadyExists, "同一请求标识已用于其他数量")
		}
		return row.fulfillment(), nil
	}
	if result, err := replay(); result != nil || err != nil {
		return result, err
	}
	enabled, err := f.commerceFulfillmentEnabled(ctx)
	if err != nil {
		if result, replayErr := replay(); result != nil || replayErr != nil {
			return result, replayErr
		}
		return nil, err
	}
	if req.GetQuantity() != 1 {
		return nil, status.Error(codes.InvalidArgument, "VPN 每次履约数量必须为一")
	}
	failure := commerceFulfillmentDisabled
	if enabled {
		request.OwnerDeptID, failure, err = f.purchaseBuyer(ctx, buyer)
		if err != nil {
			if result, replayErr := replay(); result != nil || replayErr != nil {
				return result, replayErr
			}
			return nil, err
		}
	}
	row, err := f.vpn.acceptSubscription(ctx, request, failure, req.GetPurchaseTerms())
	if err != nil {
		return nil, err
	}
	return row.fulfillment(), nil
}

// GetFulfillment 返回当前授权租户及目标买家的原持久结果。
func (f *fulfillmentBackend) GetFulfillment(ctx context.Context, req *v1.GetFulfillmentRequest) (*v1.FulfillmentResult, error) {
	if err := f.checkAvailable(); err != nil {
		return nil, err
	}
	buyer := snowflake.ID(fulfillment.ParseID(req.GetBuyerId()))
	var row subscription
	err := subscriptionRows(ctx, f.vpn.db).Where("source = ? AND create_user = 0 AND request_id = ? AND owner_user_id = ?",
		subscriptionCommerce, req.GetFulfillmentId(), buyer).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "履约不存在")
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "VPN 履约暂不可查询")
	}
	return row.fulfillment(), nil
}

func (sub subscription) fulfillment() *v1.FulfillmentResult {
	changeType := sub.ChangeType
	if changeType == "" {
		if sub.RenewalSubscriptionID != nil {
			changeType = "renew"
		} else {
			changeType = "activate"
		}
	}
	out := &v1.FulfillmentResult{
		FulfillmentId: sub.RequestID,
		Status:        fulfillment.Processing,
		ChangeType:    changeType,
		CancelState:   cancelStateName(sub.CancelState),
	}
	switch sub.CancelState {
	case cancelCancelling:
		out.Status = fulfillment.Processing
		return out
	case cancelCancelled:
		out.Status = fulfillment.NotDelivered
		if sub.FailureCode != "" {
			out.FailureCode = sub.FailureCode
		} else {
			out.FailureCode = "buyer_cancelled"
		}
		return out
	}
	switch sub.Status {
	case subscriptionQueued:
		if sub.RenewalSubscriptionID != nil || changeType == "upgrade" {
			break
		}
		if sub.HoldsSlot == subscriptionSlotFree && sub.StartsAt > 0 && sub.ExpiresAt > time.Now().Unix() {
			out.Reservation = &v1.Reservation{StartsAt: sub.StartsAt, ExpiresAt: sub.ExpiresAt}
			if sub.NextAttempt != nil {
				out.NextCheckAt = sub.NextAttempt.Unix()
			}
		} else if sub.HoldsSlot == subscriptionSlotFree && sub.StartsAt > 0 {
			out.Status = fulfillment.Uncertain
		}
	case subscriptionSending, subscriptionUncertain, subscriptionConfirming:
		out.Status = fulfillment.Uncertain
	case subscriptionDelivered:
		out.Status = fulfillment.Delivered
		out.ResourceId = strconv.FormatInt(sub.ID.Int64(), 10)
		if sub.RenewalSubscriptionID != nil {
			out.ResourceId = sub.RenewalSubscriptionID.String()
			out.RenewedExpiresAt = sub.ExpiresAt
		} else if changeType == "upgrade" && sub.SourceSubscriptionID != nil {
			out.SupersededSubscriptionId = sub.SourceSubscriptionID.String()
		}
	case subscriptionRejected:
		out.Status = fulfillment.NotDelivered
		out.FailureCode = sub.FailureCode
	}
	return out
}
