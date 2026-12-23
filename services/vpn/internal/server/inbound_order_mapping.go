// Package server 实现无绑定账户的历史订单节点确认。
package server

import (
	"context"
	"errors"
	"slices"
	"time"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type inboundOrderMapping struct {
	RequestID string       `json:"requestId"`
	Revision  snowflake.ID `json:"revision"`
	Actor     snowflake.ID `json:"actor"`
	MappedAt  time.Time    `json:"mappedAt"`
}

func canMapLegacyInboundOrder(row subscription) bool {
	return row.Source == subscriptionCommerce && row.OrderID > 0 && row.VersionID > 0 && row.Status == subscriptionQueued &&
		row.VPNAccountID == nil && row.InboundTags == nil && row.CancelState == cancelNone && row.RenewalSubscriptionID == nil &&
		row.SourceSubscriptionID == nil && row.SupersededByID == nil
}

func inboundOrderMappingView(row subscription) *v1.InboundReviewResult {
	mapping := row.InboundOrderMapping
	return &v1.InboundReviewResult{Id: row.ID.Int64(), CycleId: row.ID.Int64(), VersionId: row.VersionID.Int64(),
		OrderId: row.OrderID.Int64(), TenantId: row.TenantID, AccountId: optionalSnowflakeInt64(row.VPNAccountID), Name: row.PlanName,
		State: "verified", Reason: "legacy_order_mapped", TargetTags: row.InboundTags, RequestId: mapping.RequestID,
		ActorId: mapping.Actor.Int64(), Revision: mapping.Revision.Int64(), UpdatedAt: mapping.MappedAt.UTC().Format(time.RFC3339Nano)}
}

func (s *Server) mapLegacyInboundOrder(ctx context.Context, panel panelRow, req *v1.InboundReviewRequest, actor snowflake.ID) (*v1.InboundReviewResult, error) {
	if req.GetCycleId() <= 0 || req.GetVersionId() <= 0 || len(req.GetTargetTags()) == 0 || len(req.GetObservedTags()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "须明确指定历史订单、版本和节点映射")
	}
	var order subscription
	err := s.db.WithContext(inboundPlatformRead(ctx)).Where("id = ? AND panel_id = ? AND source = ? AND is_deleted = 0",
		req.GetCycleId(), panel.ID, subscriptionCommerce).Take(&order).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "面板历史订单不存在")
	}
	if err != nil {
		return nil, panelCatalogError(err)
	}
	ctx = tenant.WithTenant(ctx, order.TenantID)
	target := slices.Sorted(slices.Values(req.GetTargetTags()))
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, order.OwnerUserID); err != nil {
			return err
		}
		if err := subscriptionRows(ctx, tx).Where("id = ? AND panel_id = ? AND owner_user_id = ? AND version_id = ?",
			order.ID, panel.ID, order.OwnerUserID, req.GetVersionId()).Take(&order).Error; err != nil {
			return err
		}
		if mapping := order.InboundOrderMapping; mapping != nil {
			if mapping.RequestID != req.GetRequestId() || mapping.Revision.Int64() != req.GetRevision() || !slices.Equal(target, order.InboundTags) {
				return status.Error(codes.AlreadyExists, "该历史订单已有确认的节点映射")
			}
			return nil
		}
		if !canMapLegacyInboundOrder(order) {
			return status.Error(codes.FailedPrecondition, "该订单已发往面板或已有绑定账户，请核对原履约结果")
		}
		current, err := loadPanelShare(ctx, tx, panel.ID.Int64(), "")
		if err != nil {
			return err
		}
		if !current.InboundSyncOK || current.Status != 1 || current.InboundRevision.Int64() != req.GetRevision() || current.CreateProtocol != order.Protocol {
			return status.Error(codes.Aborted, "面板目录或历史订单开户协议已变化")
		}
		var version catalogVersion
		err = exactVPNTenant(tx.WithContext(ctx), "tenant_id", order.TenantID).Where("id = ? AND plan_id = ? AND published_at IS NOT NULL AND inbound_scope IS NULL",
			order.VersionID, order.PlanID).Take(&version).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return status.Error(codes.FailedPrecondition, "历史订单版本无法追溯")
		}
		if err != nil {
			return err
		}
		if err := checkInboundReviewTags(ctx, tx, current, target, false, false); err != nil {
			return err
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		order.InboundOrderMapping = &inboundOrderMapping{RequestID: req.GetRequestId(), Revision: current.InboundRevision, Actor: actor, MappedAt: now}
		order.InboundTags, order.UpdateUser, order.UpdateTime, order.NextAttempt = target, actor, now, &now
		order.LeaseToken, order.FailureCode = 0, ""
		result := subscriptionRows(ctx, tx).Where("id = ? AND status = ? AND inbound_tags IS NULL AND vpn_account_id IS NULL AND cancel_state = 0",
			order.ID, subscriptionQueued).Select("inbound_tags", "inbound_order_mapping", "update_user", "update_time", "next_attempt", "lease_token", "failure_code").UpdateColumns(&order)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return status.Error(codes.Aborted, "订单处理状态已变化，请刷新")
		}
		return nil
	})
	if err != nil {
		return nil, panelCatalogError(err)
	}
	return inboundOrderMappingView(order), nil
}
