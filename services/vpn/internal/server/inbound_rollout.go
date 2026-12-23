// Package server 实现 VPN 入站隔离、受控上架及影响查询。
package server

import (
	"context"
	"errors"
	"time"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// SetInboundRollout 保存隔离确认，并在最新账户核对及外部验证完成后开放套餐选择。
func (s *Server) SetInboundRollout(ctx context.Context, req *v1.InboundRolloutRequest) (*v1.PanelInboundCatalog, error) {
	policy, err := s.panelAccess(ctx, v1.PermissionPanelEdit)
	if err != nil {
		return nil, err
	}
	if req.GetPanelId() <= 0 || req.GetInboundId() <= 0 || req.GetRevision() <= 0 ||
		(req.GetAction() != "isolate" && req.GetAction() != "publish") {
		return nil, status.Error(codes.InvalidArgument, "入站上架参数无效")
	}
	if !req.GetIngressIsolated() || !req.GetSubscriptionHostHidden() ||
		(req.GetAction() == "publish" && (!req.GetExternalAccountsChecked() || !req.GetConnectivityChecked())) {
		return nil, status.Error(codes.FailedPrecondition, "请完成入口隔离、订阅 Host 和面板授权验证")
	}
	panel, err := loadPanel(ctx, s.db, req.GetPanelId(), "", false)
	if err != nil {
		return nil, err
	}
	client, err := s.panels.client(panel)
	if err != nil {
		return nil, panelCatalogError(err)
	}
	if err := s.checkInboundPanelVersion(ctx, panel, client); err != nil {
		return nil, err
	}
	items, err := client.ListInbounds(ctx)
	if err != nil {
		return nil, panelCatalogError(err)
	}
	var out *v1.PanelInboundCatalog
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		current, err := loadPanel(ctx, tx, req.GetPanelId(), "", true)
		if err != nil {
			return err
		}
		if current.Revision != panel.Revision || current.InboundRevision.Int64() != req.GetRevision() || !current.InboundSyncOK || current.Status != 1 {
			return status.Error(codes.Aborted, "面板或目录已变化，请刷新后重新核对")
		}
		same, err := sameInboundCatalog(ctx, tx, current.ID, items)
		if err != nil {
			return err
		}
		if !same {
			return status.Error(codes.Aborted, "远端入站目录已变化，请先保持隔离并刷新")
		}
		var node panelInbound
		if err := panelInbounds(ctx, tx, current.ID).Where("id = ? AND protocol = ? AND missing = ?", req.GetInboundId(), current.CreateProtocol, false).Take(&node).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Error(codes.NotFound, "面板的开户协议中没有该入站")
			}
			return err
		}
		if node.Status == inboundPublished {
			out, err = readPanelInbounds(ctx, tx, current)
			return err
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		updates := map[string]any{"update_user": snowflake.ID(policy.GetUserId()), "update_time": now}
		if req.GetAction() == "isolate" {
			if node.IsolatedRevision == current.InboundRevision {
				out, err = readPanelInbounds(ctx, tx, current)
				return err
			}
			updates["isolated_revision"] = current.InboundRevision
		} else {
			if node.IsolatedRevision != current.InboundRevision {
				return status.Error(codes.FailedPrecondition, "当前目录修订尚未确认入口隔离")
			}
			if err := inboundRolloutReady(ctx, tx, current, node.UpdateTime, now); err != nil {
				return err
			}
			updates["status"] = inboundPublished
			if err := panelDB(ctx, tx).Where("id = ?", current.ID).UpdateColumns(map[string]any{"inbound_sales_managed": true,
				"update_user": snowflake.ID(policy.GetUserId()), "update_time": now}).Error; err != nil {
				return err
			}
		}
		if err := panelInbounds(ctx, tx, current.ID).Where("id = ?", node.ID).UpdateColumns(updates).Error; err != nil {
			return err
		}
		out, err = readPanelInbounds(ctx, tx, current)
		return err
	})
	return out, panelCatalogError(err)
}

func (s *Server) checkInboundPanelVersion(ctx context.Context, panel panelRow, client *marzban.Client) error {
	version, err := s.cachedPanelVersion(ctx, panel.ID.Int64(), client)
	if err != nil {
		return panelCatalogError(err)
	}
	if version != "0.8.4" && version != "v0.8.4" {
		return status.Error(codes.FailedPrecondition, "当前面板版本未通过入站核对验收")
	}
	return nil
}

func inboundRolloutReady(ctx context.Context, tx *gorm.DB, panel panelRow, isolatedAt, now time.Time) error {
	db := tx.WithContext(inboundPlatformRead(ctx))
	var remaining int64
	// 核对记录必须匹配同面板、租户、远端身份及本轮目录。任何后续账户或履约变更都要求重新核对。
	err := db.Table("blade_vpn_account AS a").Where("a.panel_key = ? AND a.is_deleted = 0", panel.PanelKey).
		Where(`NOT EXISTS (SELECT 1 FROM blade_vpn_account_operation AS op
			WHERE op.panel_key = a.panel_key AND op.account_id = a.id AND op.owner_user_id = a.owner_user_id
			AND op.tenant_id COLLATE "C" = a.tenant_id COLLATE "C" AND op.remote_created_at = a.remote_created_at
			AND op.username = a.username AND op.action = 'inbounds' AND op.status = 4 AND op.is_deleted = 0
			AND op.inbound_review ->> 'revision' = ? AND op.update_time >= a.update_time AND op.create_time >= ?
			AND NOT EXISTS (SELECT 1 FROM blade_vpn_subscription AS s WHERE s.tenant_id COLLATE "C" = a.tenant_id COLLATE "C"
			AND s.owner_user_id = a.owner_user_id AND s.is_deleted = 0 AND s.update_time > op.update_time)
			AND NOT EXISTS (SELECT 1 FROM blade_vpn_account_operation AS x WHERE x.tenant_id COLLATE "C" = a.tenant_id COLLATE "C"
			AND x.account_id = a.id AND x.is_deleted = 0 AND (x.update_time > op.update_time OR x.status IN (1, 2, 3))))`, panel.InboundRevision.String(), isolatedAt).Count(&remaining).Error
	if err != nil {
		return err
	}
	if remaining > 0 {
		return status.Errorf(codes.FailedPrecondition, "还有 %d 个面板账户需要本轮授权核对", remaining)
	}
	if err := db.Model(&accountOperation{}).Where("panel_key = ? AND action = 'create' AND status IN (1, 2, 3) AND is_deleted = 0", panel.PanelKey).Count(&remaining).Error; err != nil {
		return err
	}
	if remaining > 0 {
		return status.Error(codes.FailedPrecondition, "面板还有待确认的账户创建")
	}
	err = db.Model(&subscription{}).Where("panel_id = ? AND is_deleted = 0 AND cancel_state = 0", panel.ID).
		Where("(status BETWEEN ? AND ? OR (status = ? AND (starts_at = 0 OR starts_at <= ?)) OR traffic_state = ?)",
			subscriptionSending, subscriptionConfirming, subscriptionQueued, now.Unix(), trafficPrepared).Count(&remaining).Error
	if err != nil {
		return err
	}
	if remaining > 0 {
		return status.Error(codes.FailedPrecondition, "面板还有正在生效或待确认的订阅订单")
	}
	return nil
}

func (s *Server) inboundAffected(ctx context.Context, panel panelRow, view string, after int64) ([]*v1.InboundReviewResult, error) {
	db := s.db.WithContext(inboundPlatformRead(ctx))
	var out []*v1.InboundReviewResult
	if view == "versions" {
		var rows []catalogVersion
		err := db.Where("id > ? AND published_at IS NOT NULL", after).
			Where(`(inbound_scope ->> 'panelId' = ? AND EXISTS (
				SELECT 1 FROM jsonb_array_elements(inbound_scope -> 'nodes') AS n(value)
				WHERE NOT EXISTS (SELECT 1 FROM blade_vpn_panel_inbound AS i WHERE i.panel_id = ? AND i.is_deleted = 0
				AND i.id::text = n.value ->> 'id' AND i.tag = n.value ->> 'tag' AND i.protocol = inbound_scope ->> 'protocol'
				AND i.status = ? AND i.missing = FALSE))) OR (inbound_scope IS NULL AND EXISTS (
				SELECT 1 FROM blade_vpn_panel_plan AS b JOIN blade_vpn_plan AS p ON p.id = b.plan_id AND p.is_deleted = 0
				AND p.tenant_id COLLATE "C" = b.tenant_id COLLATE "C" WHERE b.panel_id = ? AND b.status = ?
				AND b.plan_id = blade_vpn_plan_version.plan_id AND b.tenant_id COLLATE "C" = blade_vpn_plan_version.tenant_id COLLATE "C"))`,
				panel.ID.String(), panel.ID, inboundPublished, panel.ID, bindingEnabled).
			Order("id").Limit(inboundReviewLimit + 1).Find(&rows).Error
		for _, row := range rows {
			result := &v1.InboundReviewResult{Id: row.ID.Int64(), VersionId: row.ID.Int64(), TenantId: row.TenantID,
				Name: row.Name, State: "manual", Reason: "legacy_version"}
			if row.InboundScope != nil {
				result.Reason = "target_unavailable"
				for _, node := range row.InboundScope.Nodes {
					result.TargetTags = append(result.TargetTags, node.Tag)
				}
			}
			out = append(out, result)
		}
		return out, err
	}
	var rows []subscription
	now := time.Now().Unix()
	err := db.Where("panel_id = ? AND id > ? AND is_deleted = 0 AND cancel_state = 0 AND superseded_by_id IS NULL", panel.ID, after).
		Where(`inbound_order_mapping IS NOT NULL OR (inbound_tags IS NULL AND (status BETWEEN ? AND ? OR (status = ? AND starts_at > ?))) OR
			(inbound_tags IS NOT NULL AND (status BETWEEN ? AND ? OR (status = ? AND GREATEST(expires_at, service_expires_at) > ?)) AND EXISTS (
			SELECT 1 FROM jsonb_array_elements_text(inbound_tags) AS tag(value)
			WHERE NOT EXISTS (SELECT 1 FROM blade_vpn_panel_inbound AS i WHERE i.panel_id = blade_vpn_subscription.panel_id
			AND i.protocol = blade_vpn_subscription.protocol AND i.tag = tag.value AND i.is_deleted = 0 AND i.missing = FALSE
			AND (i.status = ? OR (blade_vpn_subscription.inbound_adopted AND i.status = ? AND i.reappeared = FALSE)))))`, subscriptionQueued,
			subscriptionConfirming, subscriptionDelivered, now, subscriptionQueued, subscriptionConfirming, subscriptionDelivered,
			now, inboundPublished, inboundDiscovered).Order("id").Limit(inboundReviewLimit + 1).Find(&rows).Error
	for _, row := range rows {
		if row.InboundOrderMapping != nil {
			out = append(out, inboundOrderMappingView(row))
			continue
		}
		reason := "target_unavailable"
		if row.InboundTags == nil {
			reason = "legacy_order"
		}
		out = append(out, &v1.InboundReviewResult{Id: row.ID.Int64(), CycleId: row.ID.Int64(), VersionId: row.VersionID.Int64(),
			AccountId: optionalSnowflakeInt64(row.VPNAccountID), OrderId: row.OrderID.Int64(), TenantId: row.TenantID,
			Name: row.PlanName, State: "pending", Reason: reason, TargetTags: row.InboundTags,
			LegacyOrderMappingAllowed: canMapLegacyInboundOrder(row)})
	}
	return out, err
}
